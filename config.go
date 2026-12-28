package chconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const defaultUsername = "default"
const defaultDatabase = "default"
const defaultDBPort = "9000"
const defaultHTTPPort = "8123"
const defaultHTTPSPort = "8443"
const defaultClientName = "chx"

// Method is compression codec.
type CompressMethod byte

// Possible compression methods.
const (
	CompressNone     CompressMethod = 0x00
	CompressChecksum CompressMethod = 0x02
	CompressLZ4      CompressMethod = 0x82
	CompressZSTD     CompressMethod = 0x90
)

// AfterConnectFunc is called after a new connection is established. It can be used
// to run setup queries or validate the connection before it is used.
type AfterConnectFunc func(ctx context.Context, chConn Conn) error

// ValidateConnectFunc is called to validate a connection before it is returned from the pool.
type ValidateConnectFunc func(ctx context.Context, chConn Conn) error

// GetSSLPasswordFunc is called to obtain the password for an encrypted SSL client certificate.
type GetSSLPasswordFunc func(ctx context.Context) string

// OnErrorFunc is called when a server error is received. It can be used to control whether the connection
// should be closed. Return true to close the connection (default behavior), or false to keep it open.
type OnErrorFunc func(conn Conn, err error) bool

// Config is the settings used to establish a connection to a ClickHouse server. It must be created by [ParseConfig]. A
// manually initialized Config will cause ConnectConfig to panic.
type Config struct {
	Host              string // host (e.g. localhost)
	Port              uint16
	Database          string
	User              string
	Password          string
	ClientName        string
	TLSConfig         *tls.Config // nil disables TLS
	ConnectTimeout    time.Duration
	DialFunc          DialFunc   // e.g. net.Dialer.DialContext
	LookupFunc        LookupFunc // e.g. net.Resolver.LookupHost
	ReaderFunc        ReaderFunc // e.g. bufio.Reader
	Compress          CompressMethod
	QuotaKey          string
	WriterFunc        WriterFunc
	MinReadBufferSize int

	// HTTP is whether the host is reached over HTTP, or HTTPS with a TLSConfig, and not over
	// the native protocol. ParseConfig sets it by the address.
	HTTP bool
	// HTTPPath is where ClickHouse is on the server, such as /clickhouse behind a proxy. It
	// is only for HTTP.
	HTTPPath string

	// Run-time parameters to set on connection as session default values.
	// Over HTTP they are settings that are sent with every query.
	RuntimeParams map[string]string

	Fallbacks []*FallbackConfig

	// ValidateConnect is called during a connection attempt after a successful authentication with the ClickHouse server.
	// It can be used to validate that the server is acceptable. If this returns an error the connection is closed and the next
	// fallback config is tried. This allows implementing high availability behavior.
	ValidateConnect ValidateConnectFunc

	// AfterConnect is called after ValidateConnect. It can be used to set up the connection (e.g. Set session variables
	// or prepare statements). If this returns an error the connection attempt fails.
	AfterConnect AfterConnectFunc

	// OnError is called when a server error (exception) is received. It can be used to decide whether to close
	// the connection. Return true to close the connection (default behavior), or false to keep it open.
	// If nil, the connection is always closed on server errors.
	OnError OnErrorFunc

	createdByParseConfig bool // Used to enforce created by ParseConfig rule.

	// Original connection string that was parsed into config.
	connString string
}

// ParseConfigOptions contains options that control how a config is built such as GetSSLPassword.
type ParseConfigOptions struct {
	// GetSSLPassword gets the password to decrypt a SSL client certificate. This is analogous to the the libpq function
	// PQsetSSLKeyPassHook_OpenSSL.
	GetSSLPassword GetSSLPasswordFunc
}

// Copy returns a deep copy of the config that is safe to use and modify.
// The only exception is the TLSConfig field:
// according to the tls.Config docs it must not be modified after creation.
func (c *Config) Copy() *Config {
	newConf := new(Config)
	*newConf = *c
	if newConf.TLSConfig != nil {
		newConf.TLSConfig = c.TLSConfig.Clone()
	}
	if newConf.RuntimeParams != nil {
		newConf.RuntimeParams = make(map[string]string, len(c.RuntimeParams))
		maps.Copy(newConf.RuntimeParams, c.RuntimeParams)
	}
	if newConf.Fallbacks != nil {
		newConf.Fallbacks = make([]*FallbackConfig, len(c.Fallbacks))
		for i, fallback := range c.Fallbacks {
			newFallback := new(FallbackConfig)
			*newFallback = *fallback
			if newFallback.TLSConfig != nil {
				newFallback.TLSConfig = fallback.TLSConfig.Clone()
			}
			newConf.Fallbacks[i] = newFallback
		}
	}
	return newConf
}

// ConnString returns the original connection string used to connect to the ClickHouse server.
func (c *Config) ConnString() string { return c.connString }

// FallbackConfig is additional settings to attempt a connection with when the primary Config fails to establish a
// network connection. It is used for high availability (HA) connections.
type FallbackConfig struct {
	Host      string // host (e.g. localhost)
	Port      uint16
	TLSConfig *tls.Config // nil disables TLS
	HTTP      bool        // as in Config

	address string // for HTTP: the host and the port before the lookup of the host
}

// NetworkAddress converts a ClickHouse host and port into network and address suitable for use with
// net.Dial.
func NetworkAddress(host string, port uint16) (network, address string) {
	network = "tcp"
	address = net.JoinHostPort(host, strconv.Itoa(int(port)))
	return
}

// ParseConfig builds a []*Config with default values and use CH* Env.
//
//	# Example DSN
//	user=vahid password=secret host=ch.example.com port=5432 dbname=mydb sslmode=verify-ca
//
//	# Example URL
//	clickhouse://vahid:secret@ch.example.com:9440/mydb?sslmode=verify-ca
//
// ParseConfig supports specifying multiple hosts in similar manner to libpq. Host and port may include comma separated
// values that will be tried in order. This can be used as part of a high availability system.
//
//	# Example URL
//	clickhouse://vahid:secret@foo.example.com:9000,bar.example.com:9000/mydb
//
// The address says whether a host is reached over HTTP:
//
//   - http:// and https:// use HTTP and HTTPS. The port is 8123 or 8443 when the address has none.
//   - Otherwise the port 8123 is that of HTTP, and 8443 that of HTTPS. Config.HTTP can be set to
//     false for a server that has the native protocol on such a port, and Config.TLSConfig to nil
//     if that is without TLS.
//
// HTTPS checks the certificate of the server as sslmode=verify-full, if there is no other sslmode.
//
// ParseConfig currently recognizes the following environment variable and their parameter key word equivalents passed
// via database URL or DSN:
//
//	CHHOST
//	CHPORT
//	CHDATABASE
//	CHUSER
//	CHPASSWORD
//	CHCLIENTNAME
//	CHCONNECT_TIMEOUT
//	CHSSLMODE
//	CHSSLCERT
//	CHSSLSNI
//	CHSSLKEY
//	CHSSLROOTCERT
//	CHSSLPASSWORD
//	CHSSLROOTCERT
//
// If a host name resolves into multiple addresses chconn will only try the first.
//
// In addition, ParseConfig accepts the following options:
//
//		min_read_buffer_size
//			The minimum size of the internal read buffer. Default 8192.
//		compress
//			compression method. empty string or "checksum" or "lz4" or "zstd".
//	     in the "checksum" chconn checks the checksum and not use any compress method.
//		quota_key
//			the quota key.
//		http_path
//			the path of ClickHouse on an HTTP server, such as /clickhouse behind a proxy.
//			The path of the address is the database.
func ParseConfig(connString string) (*Config, error) {
	var parseConfigOptions ParseConfigOptions
	return ParseConfigWithOptions(connString, parseConfigOptions)
}

// ParseConfigWithOptions builds a *Config from connString and options with similar behavior to the PostgreSQL standard
// C library libpq. options contains settings that cannot be specified in a connString such as providing a function to
// get the SSL password.
func ParseConfigWithOptions(connString string, options ParseConfigOptions) (*Config, error) {
	defaultSettings := defaultSettings()
	envSettings := parseEnvSettings()

	connStringSettings := make(map[string]string)
	scheme := urlScheme(connString)
	if connString != "" {
		var err error
		// connString may be a database URL or a DSN
		if scheme != "" {
			connStringSettings, err = parseURLSettings(scheme, connString)
			if err != nil {
				return nil, &parseConfigError{connString: connString, msg: "failed to parse as URL", err: err}
			}
		} else {
			connStringSettings, err = parseDSNSettings(connString)
			if err != nil {
				return nil, &parseConfigError{connString: connString, msg: "failed to parse as DSN", err: err}
			}
		}
	}

	settings := mergeSettings(defaultSettings, envSettings, connStringSettings)
	minReadBufferSize, err := strconv.Atoi(settings["min_read_buffer_size"])
	if err != nil {
		return nil, &parseConfigError{connString: connString, msg: "cannot parse min_read_buffer_size", err: err}
	}

	config := &Config{
		createdByParseConfig: true,
		Database:             settings["database"],
		User:                 settings["user"],
		Password:             settings["password"],
		RuntimeParams:        make(map[string]string),
		ClientName:           settings["client_name"],
		MinReadBufferSize:    minReadBufferSize,
		connString:           connString,
	}

	compress, knownCompress := parseCompress(settings["compress"])
	config.Compress = compress
	config.QuotaKey = settings["quota_key"]
	config.HTTPPath = settings["http_path"]

	if connectTimeoutSetting, present := settings["connect_timeout"]; present {
		connectTimeout, err := parseConnectTimeoutSetting(connectTimeoutSetting)
		if err != nil {
			return nil, &parseConfigError{connString: connString, msg: "invalid connect_timeout", err: err}
		}
		config.ConnectTimeout = connectTimeout
		config.DialFunc = makeConnectTimeoutDialFunc(connectTimeout)
	} else {
		defaultDialer := makeDefaultDialer()
		config.DialFunc = defaultDialer.DialContext
	}

	config.LookupFunc = makeDefaultResolver().LookupHost

	notRuntimeParams := map[string]struct{}{
		"host":                 {},
		"port":                 {},
		"database":             {},
		"user":                 {},
		"password":             {},
		"connect_timeout":      {},
		"sslmode":              {},
		"client_name":          {},
		"min_read_buffer_size": {},
		"sslkey":               {},
		"sslcert":              {},
		"sslrootcert":          {},
		"sslpassword":          {},
		"sslsni":               {},
		"compress":             {},
		"quota_key":            {},
		"http_path":            {},
	}

	for k, v := range settings {
		if _, present := notRuntimeParams[k]; present {
			continue
		}
		config.RuntimeParams[k] = v
	}

	fallbacks := []*FallbackConfig{}

	hosts := strings.Split(settings["host"], ",")
	ports := strings.Split(settings["port"], ",")
	sslmode := settings["sslmode"]

	for i, host := range hosts {
		var portStr string
		if i < len(ports) {
			portStr = ports[i]
		} else {
			portStr = ports[0]
		}

		port, err := parsePort(portStr)
		if err != nil {
			return nil, &parseConfigError{connString: connString, msg: "invalid port", err: err}
		}

		isHTTP, hostSSLMode := httpByAddress(scheme, strconv.Itoa(int(port)), sslmode)
		if isHTTP && !knownCompress {
			return nil, &parseConfigError{connString: connString, msg: "unknown compression method"}
		}

		settings["sslmode"] = hostSSLMode
		tlsConfig, err := configTLS(settings, host, options)
		if err != nil {
			return nil, &parseConfigError{connString: connString, msg: "failed to configure TLS", err: err}
		}

		fallbacks = append(fallbacks, &FallbackConfig{
			Host:      host,
			Port:      port,
			TLSConfig: tlsConfig,
			HTTP:      isHTTP,
		})
	}
	config.Host = fallbacks[0].Host
	config.Port = fallbacks[0].Port
	config.TLSConfig = fallbacks[0].TLSConfig
	config.HTTP = fallbacks[0].HTTP
	config.Fallbacks = fallbacks[1:]

	return config, nil
}

func defaultSettings() map[string]string {
	settings := make(map[string]string)

	settings["host"] = "localhost"
	settings["port"] = defaultDBPort
	settings["user"] = defaultUsername
	settings["database"] = defaultDatabase
	settings["client_name"] = defaultClientName
	settings["min_read_buffer_size"] = "8192"

	return settings
}

func mergeSettings(settingSets ...map[string]string) map[string]string {
	settings := make(map[string]string)

	for _, s2 := range settingSets {
		maps.Copy(settings, s2)
	}

	return settings
}

func parseEnvSettings() map[string]string {
	settings := make(map[string]string)

	nameMap := map[string]string{
		"CHHOST":            "host",
		"CHPORT":            "port",
		"CHDATABASE":        "database",
		"CHUSER":            "user",
		"CHPASSWORD":        "password",
		"CHCLIENTNAME":      "client_name",
		"CHCONNECT_TIMEOUT": "connect_timeout",
		"CHSSLMODE":         "sslmode",
		"CHSSLKEY":          "sslkey",
		"CHSSLCERT":         "sslcert",
		"CHSSLSNI":          "sslsni",
		"CHSSLROOTCERT":     "sslrootcert",
		"CHSSLPASSWORD":     "sslpassword",
	}

	for envname, realname := range nameMap {
		value := os.Getenv(envname)
		if value != "" {
			settings[realname] = value
		}
	}

	return settings
}

func parseCompress(s string) (method CompressMethod, ok bool) {
	switch s {
	case "", "none":
		return CompressNone, true
	case "checksum":
		return CompressChecksum, true
	case "lz4":
		return CompressLZ4, true
	case "zstd":
		return CompressZSTD, true
	}
	return CompressNone, false
}

// The schemes of an address.
const (
	schemeTCP   = "clickhouse"
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

const sslModeDisable = "disable"

// urlScheme returns the scheme of an address, or "" for a DSN.
func urlScheme(connString string) string {
	scheme, _, _ := strings.Cut(connString, "://")
	switch scheme {
	case schemeTCP, schemeHTTP, schemeHTTPS:
		return scheme
	}
	return ""
}

// httpByAddress returns whether a host is reached over HTTP, and its sslmode.
func httpByAddress(scheme, port, sslmode string) (isHTTP bool, hostSSLMode string) {
	switch {
	case scheme == schemeHTTPS && (sslmode == "" || sslmode == sslModeDisable), port == defaultHTTPSPort && sslmode == "":
		return true, "verify-full"
	case scheme == schemeHTTP, scheme == schemeHTTPS, port == defaultHTTPPort, port == defaultHTTPSPort:
		return true, sslmode
	}
	return false, sslmode
}

// setHTTPSettings sets what an address with the scheme http or https says, over the environment.
func setHTTPSettings(scheme, database string, settings map[string]string) error {
	sslmode := settings["sslmode"]
	switch {
	case scheme == schemeHTTPS && sslmode == sslModeDisable:
		return errors.New("an https address can't have sslmode=disable")
	case scheme == schemeHTTP && sslmode != "" && sslmode != sslModeDisable:
		return fmt.Errorf("an http address can't have sslmode=%s: use https", sslmode)
	case strings.Contains(database, "/"):
		return errors.New("the path of the address is the database: use http_path for a server behind a path")
	}
	if scheme == schemeHTTP {
		settings["sslmode"] = sslModeDisable
	}
	if settings["port"] == "" {
		settings["port"] = defaultPort(scheme)
	}
	return nil
}

func parseURLSettings(scheme, connString string) (map[string]string, error) {
	settings := make(map[string]string)

	// An http URL can't have many hosts for url.Parse.
	urlConn, err := url.Parse(strings.Replace(connString, scheme, schemeTCP, 1))
	if err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok && scheme != schemeTCP {
			err = urlErr.Err // without the other scheme
		}
		return nil, err
	}

	if urlConn.User != nil {
		settings["user"] = urlConn.User.Username()
		if password, present := urlConn.User.Password(); present {
			settings["password"] = password
		}
	}

	// Handle multiple host:port's in url.Host by splitting them into host,host,host and port,port,port.
	var hosts []string
	var ports []string
	for host := range strings.SplitSeq(urlConn.Host, ",") {
		if host == "" {
			continue
		}
		if isIPOnly(host) {
			hosts, ports = append(hosts, strings.Trim(host, "[]")), append(ports, "")
			continue
		}
		h, p, err := net.SplitHostPort(host)
		if err != nil {
			return nil, fmt.Errorf("failed to split host:port in '%s', err: %w", host, err)
		}
		if h != "" {
			hosts = append(hosts, h)
		}
		ports = append(ports, p)
	}
	if len(hosts) > 0 {
		settings["host"] = strings.Join(hosts, ",")
	}
	if port := joinPorts(scheme, ports); port != "" {
		settings["port"] = port
	}

	database := strings.TrimLeft(urlConn.Path, "/")
	if scheme != schemeTCP {
		database = strings.TrimRight(database, "/")
	}
	if database != "" {
		settings["database"] = database
	}

	nameMap := map[string]string{
		"dbname": "database",
	}

	for k, v := range urlConn.Query() {
		if k2, present := nameMap[k]; present {
			k = k2
		}

		settings[k] = v[0]
	}

	if scheme != schemeTCP {
		return settings, setHTTPSettings(scheme, database, settings)
	}
	return settings, nil
}

// joinPorts returns the ports of the hosts of a URL, which are empty where there is none. One
// port is that of every host.
func joinPorts(scheme string, ports []string) string {
	given := slices.DeleteFunc(slices.Clone(ports), func(p string) bool { return p == "" })
	if len(given) < 2 {
		return strings.Join(given, "")
	}
	ports = slices.Clone(ports)
	for i, p := range ports {
		if p == "" {
			ports[i] = defaultPort(scheme)
		}
	}
	return strings.Join(ports, ",")
}

func defaultPort(scheme string) string {
	switch scheme {
	case schemeHTTP:
		return defaultHTTPPort
	case schemeHTTPS:
		return defaultHTTPSPort
	}
	return defaultDBPort
}

func isIPOnly(host string) bool {
	return net.ParseIP(strings.Trim(host, "[]")) != nil || !strings.Contains(host, ":")
}

var asciiSpace = [256]uint8{'\t': 1, '\n': 1, '\v': 1, '\f': 1, '\r': 1, ' ': 1}

func parseDSNSettings(s string) (map[string]string, error) {
	settings := make(map[string]string)

	nameMap := map[string]string{
		"dbname": "database",
	}

	for s != "" {
		var key, val string
		eqIdx := strings.IndexRune(s, '=')
		if eqIdx < 0 {
			return nil, ErrInvalidDSN
		}

		key = strings.Trim(s[:eqIdx], " \t\n\r\v\f")
		s = strings.TrimLeft(s[eqIdx+1:], " \t\n\r\v\f")
		if s == "" {
		} else if s[0] != '\'' {
			end := 0
			for ; end < len(s); end++ {
				if asciiSpace[s[end]] == 1 {
					break
				}
				if s[end] == '\\' {
					end++
					if end == len(s) {
						return nil, ErrInvalidBackSlash
					}
				}
			}
			val = strings.ReplaceAll(strings.ReplaceAll(s[:end], "\\\\", "\\"), "\\'", "'")
			if end == len(s) {
				s = ""
			} else {
				s = s[end+1:]
			}
		} else { // quoted string
			s = s[1:]
			end := 0
			for ; end < len(s); end++ {
				if s[end] == '\'' {
					break
				}
				if s[end] == '\\' {
					end++
				}
			}
			if end == len(s) {
				return nil, ErrInvalidquoted
			}
			val = strings.ReplaceAll(strings.ReplaceAll(s[:end], "\\\\", "\\"), "\\'", "'")
			if end == len(s) {
				s = ""
			} else {
				s = s[end+1:]
			}
		}

		if k, ok := nameMap[key]; ok {
			key = k
		}

		if key == "" {
			return nil, ErrInvalidDSN
		}

		settings[key] = val
	}

	return settings, nil
}

// configTLSVerifyCA configures TLS to verify the server's certificate chain
// without hostname verification. This emulates libpq's verify-ca behavior.
//
// See https://github.com/golang/go/issues/21971#issuecomment-332693931
// and https://pkg.go.dev/crypto/tls?tab=doc#example-Config-VerifyPeerCertificate
func configTLSVerifyCA(tlsConfig *tls.Config) {
	tlsConfig.InsecureSkipVerify = true
	//nolint:gosec // verify-ca mode uses VerifyPeerCertificate without VerifyConnection
	tlsConfig.VerifyPeerCertificate = func(certificates [][]byte, _ [][]*x509.Certificate) error {
		certs := make([]*x509.Certificate, len(certificates))
		for i, asn1Data := range certificates {
			cert, err := x509.ParseCertificate(asn1Data)
			if err != nil {
				return fmt.Errorf("failed to parse certificate from server: %w", err)
			}
			certs[i] = cert
		}

		// Leave DNSName empty to skip hostname verification.
		opts := x509.VerifyOptions{
			Roots:         tlsConfig.RootCAs,
			Intermediates: x509.NewCertPool(),
		}
		// Skip the first cert because it's the leaf. All others
		// are intermediates.
		for _, cert := range certs[1:] {
			opts.Intermediates.AddCert(cert)
		}
		_, err := certs[0].Verify(opts)
		return err
	}
}

//nolint:funlen,gocyclo
func configTLS(settings map[string]string, thisHost string, parseConfigOptions ParseConfigOptions) (*tls.Config, error) {
	host := thisHost
	sslmode := settings["sslmode"]
	sslrootcert := settings["sslrootcert"]
	sslcert := settings["sslcert"]
	sslkey := settings["sslkey"]
	sslpassword := settings["sslpassword"]
	sslsni := settings["sslsni"]

	if sslmode == "" || sslmode == sslModeDisable {
		return nil, nil
	}
	if sslsni == "" {
		sslsni = "1"
	}

	tlsConfig := &tls.Config{}

	switch sslmode {
	case "insecure":
		tlsConfig.InsecureSkipVerify = true
	case "require":
		// If a root cert is provided, behave like verify-ca.
		// Otherwise, skip verification entirely.
		if sslrootcert != "" {
			configTLSVerifyCA(tlsConfig)
		} else {
			tlsConfig.InsecureSkipVerify = true
		}
	case "verify-ca":
		configTLSVerifyCA(tlsConfig)
	case "verify-full":
		tlsConfig.ServerName = host
	default:
		return nil, ErrSSLModeInvalid
	}
	if sslrootcert != "" {
		caCertPool := x509.NewCertPool()

		caPath := sslrootcert
		caCert, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("unable to read CA file: %w", err)
		}

		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, ErrAddCA
		}

		tlsConfig.RootCAs = caCertPool
		tlsConfig.ClientCAs = caCertPool
	}

	if (sslcert != "" && sslkey == "") || (sslcert == "" && sslkey != "") {
		return nil, ErrMissCertRequirement
	}

	if sslcert != "" && sslkey != "" {
		buf, err := os.ReadFile(sslkey)
		if err != nil {
			return nil, fmt.Errorf("unable to read sslkey: %w", err)
		}
		block, _ := pem.Decode(buf)
		if block == nil {
			return nil, errors.New("failed to decode sslkey")
		}
		var pemKey []byte
		var decryptedKey []byte
		var decryptedError error
		// If PEM is encrypted, attempt to decrypt using pass phrase
		//nolint:staticcheck
		if x509.IsEncryptedPEMBlock(block) {
			// Attempt decryption with pass phrase
			// NOTE: only supports RSA (PKCS#1)
			if sslpassword != "" {
				//nolint:ineffassign
				decryptedKey, decryptedError = x509.DecryptPEMBlock(block, []byte(sslpassword))
			}
			// if sslpassword not provided or has decryption error when use it
			// try to find sslpassword with callback function
			if sslpassword == "" || decryptedError != nil {
				if parseConfigOptions.GetSSLPassword != nil {
					sslpassword = parseConfigOptions.GetSSLPassword(context.Background())
				}
				if sslpassword == "" {
					return nil, fmt.Errorf("unable to find sslpassword")
				}
			}
			//nolint:staticcheck
			decryptedKey, decryptedError = x509.DecryptPEMBlock(block, []byte(sslpassword))
			// Should we also provide warning for PKCS#1 needed?
			if decryptedError != nil {
				return nil, fmt.Errorf("unable to decrypt key: %w", err)
			}

			pemBytes := pem.Block{
				Type:  "RSA PRIVATE KEY",
				Bytes: decryptedKey,
			}
			pemKey = pem.EncodeToMemory(&pemBytes)
		} else {
			pemKey = pem.EncodeToMemory(block)
		}
		certfile, err := os.ReadFile(sslcert)
		if err != nil {
			return nil, fmt.Errorf("unable to read cert: %w", err)
		}
		cert, err := tls.X509KeyPair(certfile, pemKey)
		if err != nil {
			return nil, fmt.Errorf("unable to load cert: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	// Set Server Name Indication (SNI), if enabled by connection parameters.
	// Per RFC 6066, do not set it if the host is a literal IP address (IPv4
	// or IPv6).
	if sslsni == "1" && net.ParseIP(host) == nil {
		tlsConfig.ServerName = host
	}
	return tlsConfig, nil
}

func parsePort(s string) (uint16, error) {
	port, err := strconv.ParseUint(s, 10, 16)
	if err != nil {
		return 0, err
	}
	if port < 1 || port > math.MaxUint16 {
		return 0, ErrPortInvalid
	}
	return uint16(port), nil
}

func makeDefaultDialer() *net.Dialer {
	return &net.Dialer{KeepAlive: 5 * time.Minute}
}

func makeDefaultResolver() *net.Resolver {
	return net.DefaultResolver
}

func parseConnectTimeoutSetting(s string) (time.Duration, error) {
	timeout, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	if timeout < 0 {
		return 0, ErrNegativeTimeout
	}
	return time.Duration(timeout) * time.Second, nil
}

func makeConnectTimeoutDialFunc(timeout time.Duration) DialFunc {
	d := makeDefaultDialer()
	d.Timeout = timeout
	return d.DialContext
}
