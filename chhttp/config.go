package chhttp

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/vahid-sohrabloo/chconn/v3"
)

// Config is how a Client reaches the server.
//
// Deprecated: use [chconn.Config].
type Config struct {
	// URL is where requests go: http or https, a host, and a path if the server is behind
	// one. It has no user, no password and no parameters.
	URL string
	// Database is the default database. It is that of the user when empty.
	Database string
	// User and Password are sent in headers. The user is "default" when empty.
	User, Password string
	// Compress is how data is compressed. The server always sends LZ4: the method is that
	// of inserts.
	Compress chconn.CompressMethod
	// Settings are sent with every query.
	Settings chconn.Settings
	// HTTPClient sends the requests, for a TLS config, a proxy or a transport of your
	// own. Its Timeout ends a query that takes longer, also while its result is read.
	// Redirects are never followed, as the other host would get the password.
	HTTPClient *http.Client
}

// ParseConfig reads an address such as
//
//	https://user:password@host:8443/database?compress=lz4&max_execution_time=60
//
// compress is none, checksum, lz4 or zstd. The other parameters are settings that are sent with every query. The port is that of the
// scheme, 80 or 443, when there is none; that of ClickHouse is 8123 or 8443.
//
// Deprecated: use [chconn.ParseConfig], where the port is 8123 or 8443 when there is none.
func ParseConfig(dsn string) (*Config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		// The error has the address in it, and with that the password.
		return nil, errors.New("chhttp: the address is not a valid URL")
	}
	config := &Config{Database: strings.Trim(u.Path, "/"), User: u.User.Username()}
	if strings.Contains(config.Database, "/") {
		return nil, errors.New("chhttp: the path of the address is the database: set Config.URL for a server behind a path")
	}
	config.Password, _ = u.User.Password()
	params, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("chhttp: the parameters of the address are not valid")
	}
	switch method := params.Get("compress"); method {
	case "", "none":
	case "checksum":
		config.Compress = chconn.CompressChecksum
	case "lz4":
		config.Compress = chconn.CompressLZ4
	case "zstd":
		config.Compress = chconn.CompressZSTD
	default:
		return nil, fmt.Errorf("chhttp: unknown compression method %q", method)
	}
	delete(params, "compress")
	for name, values := range params {
		config.Settings = append(config.Settings, chconn.Setting{Name: name, Value: values[len(values)-1]})
	}
	config.URL = (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: "/"}).String()
	return config, nil
}

// address checks the URL of the config.
func (c *Config) address() (*url.URL, error) {
	u, err := url.Parse(c.URL)
	switch {
	case err != nil:
		return nil, errors.New("chhttp: Config.URL is not a valid URL")
	case u.Scheme != "http" && u.Scheme != "https":
		return nil, fmt.Errorf("chhttp: the scheme of the address is %q, not http or https", u.Scheme)
	case u.Hostname() == "":
		return nil, errors.New("chhttp: the address has no host")
	case u.User != nil || u.RawQuery != "" || u.Fragment != "":
		return nil, errors.New("chhttp: Config.URL has a user, parameters or a fragment")
	}
	if !strings.HasSuffix(u.Path, "/") {
		u.Path += "/"
		u.RawPath = ""
	}
	return u, nil
}
