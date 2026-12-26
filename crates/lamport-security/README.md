# lamport-security

Security for Lamport, apart from any client protocol:

- `authorization`: roles (`worker`, `read`, `write`, `admin`) for the whole system and per context, and the decision whether a caller may do what an operation needs. This is Temporal's default authorizer, with contexts where Temporal has namespaces.
- `jwt`: a caller's claims from a JSON Web Token issued by an OIDC identity provider, checked with the keys of its JWKS documents, which are refreshed periodically. This is Temporal's default claim mapper and token key provider, but stricter on the token: it has to say when it expires, and to name the issuer if one is configured. Permissions are `<context>:<role>`, or `lamport-system:<role>` for the whole system.
- `tls`: certificates and keys from PEM files, rustls configurations for listeners (optionally requiring client certificates) and for clients, and a TLS listener for HTTP.
- `audit`: the audit log, as log events under the target `lamport::audit`.

A frontend decides which of its operations needs which access in which scope, and where a call carries its token.
