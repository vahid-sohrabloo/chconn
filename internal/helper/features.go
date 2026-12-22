package helper

const (
	DbmsMinRevisionWithClientInfo                        = 54032
	DbmsMinRevisionWithServerTimezone                    = 54058
	DbmsMinRevisionWithQuotaKeyInClientInfo              = 54060
	DbmsMinRevisionWithServerDisplayName                 = 54372
	DbmsMinRevisionWithVersionPatch                      = 54401
	DbmsMinRevisionWithClientWriteInfo                   = 54420
	DbmsMinRevisionWithSettingsSerializedAsStrings       = 54429
	DbmsMinRevisionWithInterServerSecret                 = 54441
	DbmsMinRevisionWithOpenTelemetry                     = 54442
	DbmsMinProtocolVersionWithDistributedDepth           = 54448
	DbmsMinProtocolVersionWithInitialQueryStartTime      = 54449
	DbmsMinProtocolVersionWithParallelReplicas           = 54453
	DbmsMinProtocolWithCustomSerialization               = 54454
	DbmsMinProtocolWithQuotaKey                          = 54458
	DbmsMinProtocolWithParameters                        = 54459
	DbmsMinProtocolWithServerQueryTimeInProgress         = 54460
	DbmsMinProtocolVersionWithPasswordComplexityRules    = 54461
	DbmsMinRevisionWithInterserverSecretV2               = 54462
	DbmsMinProtocolVersionWithTotalBytesInProgress       = 54463
	DbmsMinProtocolVersionWithTimezoneUpdates            = 54464
	DbmsMinRevisionWithSparseSerialization               = 54465
	DbmsMinRevisionWithRowsBeforeAggregation             = 54469
	DbmsMinProtocolVersionWithChunkedPackets             = 54470
	DbmsMinRevisionWithVersionedParallelReplicas         = 54471
	DbmsMinProtocolWithInterserverExternallyGrantedRoles = 54472
	DbmsMinRevisionWithV2DynamicAndJSONSerialization     = 54473
	DbmsMinRevisionWithServerSettings                    = 54474
	DbmsMinRevisionWithQueryAndLineNumbers               = 54475
	DbmsMinRevisionWithJWTInInterserver                  = 54476
	DbmsMinRevisionWithQueryPlanSerialization            = 54477
	DbmsMinRevisionWithVersionedClusterFunction          = 54479
	DbmsMinRevisionWithCompressedLogsProfileEvents       = 54481
	DbmsMinRevisionWithClientAgentInClientInfo           = 54485
	DbmsMinProtocolVersionWithInternalQueryFlag          = 54486
	DbmsMinProtocolVersionWithInterserverCurrentRoles    = 54488
	// From this revision a String column holds the end offset of each value,
	// then all the bytes, where before each value had its length in front.
	DbmsMinRevisionWithStringSizeStream = 54492

	// ClientTCPVersion stays below 54482: from there on the server sends
	// columns in the Replicated serialization, and from 54483 Nullable columns
	// in the Sparse one. The columns read neither.
	ClientTCPVersion = DbmsMinRevisionWithCompressedLogsProfileEvents
)
