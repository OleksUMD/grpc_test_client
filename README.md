# Simple gRPC client
Test gRPC client with predefined methods calls.

## Prerequisites

### All the following tools should be installed before trying to run the client
* [Go](https://go.dev/)
* [OpenSSL](https://github.com/openssl/openssl#build-and-install)

### Generate TLS certificates for the client
* Create directory `certs` in the root directory of the client project
> `$ mkdir certs`
* Copy `openssl.sh` script from the [server repository](https://github.com/OleksUMD/grpc_test_server)
to the root directory of the client project.
* Create .env file with corresponding variables(follow the instructions in the server repository)
* Run the script: `$ ./openssl.sh`

## Steps to run the project
> N.B. Tested only on Ubuntu 24.04 with Go 1.26.5
* Download and start the server from [this repository](https://github.com/OleksUMD/grpc_test_server):
* Run `main.go` file:
`$ go run cmd/main.go`
* Uncomment one or more methods in the main function inside the main.go file(optional) and rerun the client.
