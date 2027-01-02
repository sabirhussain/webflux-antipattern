# Installing hey

[`hey`](https://github.com/rakyll/hey) is a small HTTP load generator. `scripts/load_test_scheduler.sh`
uses it to demonstrate [scheduler misuse](scheduler-misuse.md). Pick one of the options below, then check
the install with:

```bash
hey -n 1 http://example.com
```

The download links below are the pre-built binaries listed in the
[hey README](https://github.com/rakyll/hey#installation); check there if one has moved.

## macOS

With [Homebrew](https://brew.sh):

```bash
brew install hey
```

## Linux

Download the pre-built binary and put it on your `PATH`:

```bash
curl -L -o hey https://hey-release.s3.us-east-2.amazonaws.com/hey_linux_amd64
chmod +x hey
sudo mv hey /usr/local/bin/
```

## Windows

1. Download [`hey_windows_amd64`](https://hey-release.s3.us-east-2.amazonaws.com/hey_windows_amd64) and
   rename it to `hey.exe`.
2. Move it to a folder on your `PATH`, or add its folder to `PATH` (*System Properties → Environment
   Variables*).
3. Open a new terminal and run `hey -n 1 http://example.com`.

`load_test_scheduler.sh` is a bash script, so on Windows run it from Git Bash or WSL. Inside WSL, follow
the Linux steps instead.

## Any OS, with Go

If Go is installed:

```bash
go install github.com/rakyll/hey@latest
```

The binary lands in `$(go env GOPATH)/bin`; make sure that folder is on your `PATH`.
