# bazz

A tiny single-file Go client for Bazel **Remote Execution API v2**.

It:

- computes the most common directory among input files (input prefix)
- uploads inputs to the remote CAS under paths relative to that prefix
- runs a command remotely
- downloads declared output files and writes them into the current directory, preserving paths relative to the most common output directory (output prefix)

![](example.png)

## Usage

```bash
go build -o bazz .

./bazz \
  -addr executor.example.com:8980 \
  -tls-cert ca.pem \
  -instance my-instance \
  -in /abs/path/work/src/a.txt -in /abs/path/work/src/b.txt \
  -out /abs/path/work/out/result.bin -out /abs/path/work/out/logs/build.log \
  -env FOO=bar -env BAZ=qux \
  -- \
  sh -lc 'cat a.txt b.txt > ../out/result.bin; echo ok > ../out/logs/build.log'
```

Notes:

- If `-tls-cert` is omitted, the client uses insecure gRPC (plaintext).
- `-instance` is optional; many deployments require it.
- Inputs must be files (directories aren’t supported).
- Outputs must be listed explicitly; only `ActionResult.output_files` are downloaded.

## Flags

- `-addr`: remote executor gRPC address (required)
- `-tls-cert`: CA cert to trust (optional)
- `-tls-server-name`: TLS server name override (optional)
- `-instance`: instance name (optional)
- `-in`: input file path (repeatable or comma-separated)
- `-out`: expected output file path (repeatable or comma-separated)
- `-env`: environment variable `KEY=VALUE` (repeatable)
- `-workdir`: remote working directory relative to input root (optional)
- `-timeout`: execution timeout (default 10m)
- `-dry-run`: print computed prefixes and planned command without network calls
