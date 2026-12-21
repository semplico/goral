# Installation

You can download Goral binary with 

```sh
curl --proto '=https' --tlsv1.2 -sSf https://semplico.github.io/goral/download.sh | sh
```

<details>
  <summary>or by downloading a prebuilt binary from <a href="https://github.com/semplico/goral/releases" target="_blank">the releases page</a> manually
</summary>

```sh
wget https://github.com/semplico/goral/releases/download/0.1.23/goral-0.1.23-x86_64-unknown-linux-gnu.tar.gz
tar -xzf goral-0.1.23-x86_64-unknown-linux-gnu.tar.gz
cd goral-0.1.23-x86_64-unknown-linux-gnu/
shasum -a 256 -c sha256_checksum.txt 
```
</details>

<details>
  <summary>or from source</summary>

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
git clone --depth 1 https://github.com/semplico/goral
cd goral
RUSTFLAGS='-C target-feature=+crt-static' cargo build --release --target <target triple>
```
</details>

To run a binary
```sh
goral -c config.toml --id myhost
```

where an `myhost` is an identifier of the machine (no more than 8 chars) and an example `config.toml` can be

```toml
[general]
service_account_credentials_path = "/etc/goral_service_account.json"
messenger.specific.chat_id = "-000000000000"
messenger.url = "https://api.telegram.org/bot12345678:XXXXXxxxxx-XXXddxxss-XXX/sendMessage"

[healthcheck]
spreadsheet_id = "<spreadsheet_id_1>"
messenger.specific.chat_id = "-111111111111"
messenger.url = "https://api.telegram.org/bot12345678:XXXXXxxxxx-XXXddxxss-XXX/sendMessage"
messenger.send_google_append_error = false
autotruncate_at_usage_percent = 90
[[healthcheck.liveness]]
name = "backend"
type = "Http"
endpoint = "http://127.0.0.1:8080"

[logs]
spreadsheet_id = "<spreadsheet_id_2>"
messenger.url = "https://discord.com/api/webhooks/123456789/xxxxx-XXXXX"
autotruncate_at_usage_percent = 90

[metrics]
spreadsheet_id = "<spreadsheet_id_3>"
messenger.specific.token = "xoxb-123-456-XXXXXX"
messenger.specific.channel = "XXXXXXXX"
messenger.url = "https://slack.com/api/chat.postMessage"
autotruncate_at_usage_percent = 90
[[metrics.target]]
endpoint = "http://127.0.0.1:8080/metrics"
name = "backend"

[system]
spreadsheet_id = "<spreadsheet_id_4>"
messenger.url = "https://discord.com/api/webhooks/101010101/xxxxx-XXXXX"
autotruncate_at_usage_percent = 90
mounts = ["/", "/var"]
process_names = ["goral", "mybackend"]

[kv]
spreadsheet_id = "<spreadsheet_id_5>"
port = 50000
```

## Check the configuration

You can check the configuration before running Goral (or before restarting it after a change):

```sh
goral check -c config.toml --id myhost
```

It prints a line per check and reports:
* errors in the configuration file and in the overriding `GORAL__` environment variables
* a service account file which is missing, unreadable or has an invalid key
* a host identifier which is too long (if the optional `--id` is provided)
* a warning if [truncation limits](./services.md#storage-quota) of a spreadsheet sum up to more than 100%

The exit code is `0` if there are no errors (warnings are allowed), so the command can be used in deployment scripts.

No network is used by default. With the `--online` flag Goral also logs in to Google and checks that every configured spreadsheet can be read:

```sh
goral check -c config.toml --id myhost --online
```

Nothing is written to spreadsheets or sent to messengers. So the command doesn't check that the service account is allowed to edit spreadsheets, that messenger tokens and chat ids are correct, or that healthcheck and metrics endpoints are reachable.

See also [Services](./services.md) and [Recommended deployment](./recommended-deployment.md).
