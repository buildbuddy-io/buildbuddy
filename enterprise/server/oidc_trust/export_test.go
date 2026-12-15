package oidc_trust

// NewIssuerCacheForTest returns a cache that contacts issuers with the given
// HTTP client. Tests use it to reach local issuers, which the client from
// NewIssuerCache blocks.
var NewIssuerCacheForTest = newIssuerCache
