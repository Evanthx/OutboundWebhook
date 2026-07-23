# outbound-webhook-service

A Nexus service that performs an outbound HTTP request on behalf of a caller in
another namespace. Its single operation, `invoke-webhook`, accepts a request
describing the call (URL, method, headers, query params, auth, body) and returns
the structured response. Failures are classified as rate-limited, user-facing, or
transient, and rate limiting is handled with a wait-and-retry loop.
