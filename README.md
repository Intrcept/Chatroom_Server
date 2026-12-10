# Chatroom_Server
A TLS-encrypted chatroom server programmed in Rust.

## Run the server

Add openssl to temp PATH in each shell instance:

```sh
$env:Path += ';C:\Program Files\OpenSSL-Win64\bin'
openssl version
```

The server loads a PEM certificate named `cert.pem` and its private key named
`key.pem` from its current working directory. Generate a self-signed
certificate for local testing with OpenSSL:

```sh
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -sha256 -days 365 -nodes -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

Keep `key.pem` private. Start the server from the directory containing both
files:

```sh
cargo run --bin chatroom_server
```

The server listens on port `3500`.

## Test with OpenSSL

In another terminal, connect with OpenSSL and trust the self-signed
certificate for this test:

```sh
openssl s_client -connect 127.0.0.1:3500 -servername localhost -CAfile cert.pem -verify_return_error -crlf
```

After the TLS handshake succeeds, enter chat commands, each followed by Enter:

```text
JOIN Alice
PUBLIC Hello over TLS
EXIT
```

The server returns the protocol status lines and room messages through the
encrypted connection. Open a second `s_client` connection to test messages
between participants. On OpenSSL versions that do not support `-addext`, omit
that option when generating the certificate and connect using `localhost`.
