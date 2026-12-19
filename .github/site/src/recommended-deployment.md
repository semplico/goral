# Recommended deployment

Goral follows a fail-fast approach - if something violates assumptions (marked with `assert:`), the safest thing is to panic and restart. It doesn't behave like that for recoverable errors, of course. For example, if Goral cannot send a message via messenger, it will try to message via General service notifications and its logs. And will continue working and collecting data. If it cannot connect to Google API, it will retry first.

For some services like healthcheck you may want to suppress sending of Google API errors with 

```toml
messenger.send_google_append_error = false
```

to minimize unactionable notifications. Failure to append rows to a spreadsheet doesn't impact [rules notifications](./rules.md) and [healthchecks](./healthcheck.md) as they are triggered before an append operation.

There is also a case of fatal errors (e.g. `MissingToken error` for Google API which usually means that system time has skewed). In that case only someone outside can help. And in case of such panics Goral first tries to notify you via a messenger configured for General service to let you know immediately.

## Linux

So following Erlang's idea of [supervision trees](https://adoptingerlang.org/docs/development/supervision_trees/) we recommend to run Goral as a systemd service under Linux for automatic restarts in case of panics and other issues. 

1. [Install](./installation.md) Goral
2. Make it system-wide available as an executable
```sh
sudo mv goral /usr/local/bin/goral
```
3. An example systemd configuration (can be created with `sudo systemctl edit --force --full goral.service`):
```
[Unit]
Description=Goral observability daemon
After=network.target
StartLimitIntervalSec=0

[Service]
Type=simple
ExecStart=/usr/local/bin/goral -c /etc/goral.toml --id myhost
Restart=always
User=myuser

[Install]
WantedBy=multi-user.target
```

A hardened version (recommended)
```
# /etc/systemd/system/{{ goral_service_name }}.service
# goral: host and healthcheck observability daemon (Rust). Sandbox derived from reading its source:
#   - writes NO files (state goes to Google Sheets, logs to stdout) -> the whole filesystem can be read-only, no StateDirectory;
#   - reads /proc (sysinfo: cpu, memory, network, processes) -> ProcSubset=all, and ProtectProc=default only if it must see all processes;
#   - runs "ssh -V", "dpkg --compare-versions" and "hwe-support-status" and optional user-defined command probes -> execve must stay allowed;
#   - reads /var/log/auth.log (optional, group adm) for the SSH access log;
#   - connects out: HTTPS to Google (Sheets + OAuth2) and the chat messenger, HTTPS to api.launchpad.net (openssh updates check), probe targets;
#   - listens on NO port, unless goral_kv_port is set: then ONLY that TCP port may be bound (SocketBindAllow/SocketBindDeny).
#
# Reference: systemd.exec(5), systemd.resource-control(5)
# Verify the result with: systemd-analyze security {{ goral_service_name }}

[Unit]
# Human-readable name shown in "systemctl status" and the journal.
Description=goral observability daemon
# Ordering only: needs the network and DNS for Google and the messenger.
After=network-online.target nss-lookup.target
# Pulls network-online.target in so "After=" is effective.
Wants=network-online.target
# Never give up restarting: monitoring that stays dead is worse than a crash loop in the journal.
StartLimitIntervalSec=0

[Service]
# goral runs in the foreground; systemd tracks it directly.
Type=simple
# A dedicated user. It cannot read the secrets on disk and owns nothing. (Per the goral docs the process list of the "open files" metric is limited to this user's processes.)
User={{ goral_user }}
# Primary group of the process.
Group={{ goral_group }}
# Group "adm" may read /var/log/auth.log, which goral parses for SSH logins. That is the only extra access granted.
SupplementaryGroups=adm
# Secrets are NOT readable by the goral user from disk: systemd (as root) copies these files into a private in-memory directory visible only to this service: /run/credentials/{{ goral_service_name }}.service/ (needs systemd >= 247).
LoadCredential=goral.toml:{{ goral_config_dir }}/goral.toml
# The Google service account key, same mechanism.
LoadCredential=service_account.json:{{ goral_config_dir }}/service_account.json
# -c: configuration file (from the credentials directory); --id: the name of this host in sheets and messages.
ExecStart={{ goral_binary }} -c /run/credentials/{{ goral_service_name }}.service/goral.toml --id {{ goral_host_id }}
# Restart after any exit, including panics (goral docs recommendation).
Restart=always
# Wait 5s between restarts.
RestartSec=5
# goral shuts down gracefully on SIGTERM and flushes data to the spreadsheet: allow its graceful timeout plus margin.
TimeoutStopSec={{ goral_graceful_timeout_secs | int + 15 }}
# A monitor needs few descriptors.
LimitNOFILE=4096
# Files it might create (none expected) are private.
UMask=0077
# Low CPU priority: the main application wins when the (single) CPU is contended.
Nice=10

# ---------- Filesystem / kernel protection ----------
# The whole filesystem is read-only: goral writes nothing locally.
ProtectSystem=strict
# /home, /root and /run/user are invisible. If you monitor a separate /home mount (goral_mounts) change this to read-only.
ProtectHome=yes
# Private, empty /tmp and /var/tmp.
PrivateTmp=yes
# Minimal /dev: goral reads disk statistics from /proc, not from device nodes.
PrivateDevices=yes
# Kernel tunables (/proc/sys, /sys) are read-only.
ProtectKernelTunables=yes
# No kernel module loading.
ProtectKernelModules=yes
# No access to the kernel log.
ProtectKernelLogs=yes
# Read-only cgroup filesystem.
ProtectControlGroups=yes
# No clock changes.
ProtectClock=yes
# No hostname changes.
ProtectHostname=yes
# goral reports the top CPU/memory/disk processes and tracks process_names, so it must see ALL processes in /proc (goral_see_all_processes=true). It can only read what the kernel allows an unprivileged user to read.
ProtectProc=default
# sysinfo reads system-wide files (/proc/stat, meminfo, net/dev, diskstats), so the whole of /proc must be exposed, not just the pid part.
ProcSubset=all
# SysV/POSIX IPC objects of this user are removed when the service stops.
RemoveIPC=yes
# Own kernel session keyring.
KeyringMode=private

# ---------- Privileges ----------
# Can never gain privileges. Safe: the helper commands it runs (ssh -V, hwe-support-status) need none.
NoNewPrivileges=yes
# No capabilities at all (no privileged ports, nothing to bind).
CapabilityBoundingSet=
# No personality() switching.
LockPersonality=yes
# No setuid/setgid files can be created.
RestrictSUIDSGID=yes
# No new namespaces.
RestrictNamespaces=yes
# No real-time scheduling.
RestrictRealtime=yes
# IPv4/IPv6 for Google, the messenger and probes; unix sockets for the journal and the DNS stub. No netlink or packet sockets: its source reads /proc/net/dev instead.
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX

# ---------- Network ----------
# goral talks to PUBLIC services (Google APIs, Telegram) whose addresses change, so there is no allow-list; instead every PRIVATE range is blocked (RFC1918, CGNAT, link-local/cloud metadata, IPv6 ULA). A command or URL probe in the config therefore can't be turned against internal hosts.
IPAddressDeny=10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 100.64.0.0/10 169.254.0.0/16 fc00::/7 fe80::/10
# Loopback stays open: local probes. Add private targets via goral_extra_allowed_addresses.
IPAddressAllow=localhost {{ goral_extra_allowed_addresses | join(' ') }}
# goral's KV server listens on TCP {{ goral_kv_port }} (set the listen address to 127.0.0.1 in goral.toml; this directive limits the PORT only).
SocketBindAllow=tcp:{{ goral_kv_port }}
# Everything else may not be bound.
SocketBindDeny=any

# ---------- System calls ----------
# Native architecture only.
SystemCallArchitectures=native
# seccomp allow-list of normal service syscalls; it includes execve, which the helper commands need.
SystemCallFilter=@system-service
# Denied syscalls return EPERM instead of killing the process (easier to debug).
SystemCallErrorNumber=EPERM
# No memory that is writable AND executable. goral is Rust with rustls; the helper commands inherit this too. Disable with goral_memory_deny_write_execute=false if hwe-support-status (Python) fails.
MemoryDenyWriteExecute=yes

[Install]
# Start at normal multi-user boot.
WantedBy=multi-user.target
```

*Note*: `User=myuser` will limit `top_open_files` for [System](./system.md) to processes only under `myuser`. So if you monitor open file descriptors of some process, make sure to run both it and Goral under the same user.

4. Create a service account file (e.g. at `/etc/goral_service_account.json`) and a config file `/etc/goral.toml`
5. [Check the configuration](./installation.md#check-the-configuration) under the same user which runs Goral, so that file permissions are checked as well
```sh
sudo -u myuser /usr/local/bin/goral check -c /etc/goral.toml --id myhost --online
```
If the service has `GORAL__` environment variables, provide them to the command too. For the hardened version the files are not readable by the Goral user and `/run/credentials/...` exists only while the service is running, so run the check as root with the original paths:
```sh
sudo GORAL__GENERAL__SERVICE_ACCOUNT_CREDENTIALS_PATH={{ goral_config_dir }}/service_account.json {{ goral_binary }} check -c {{ goral_config_dir }}/goral.toml --id {{ goral_host_id }} --online
```
6. Enable for restart after boot `sudo systemctl enable goral`
7. Start the service `sudo systemctl start goral`

Then to check errors in Goral's log (if any error is reported via a messenger):

```sh
sudo journalctl --no-pager -u goral -g ERROR
```

If you plan to use [System](./system.md) service then you should not containerize Goral to get the actual system data.
Goral implements a graceful shutdown (its duration is configured) for SIGINT (Ctrl+C) and SIGTERM signals to safely send all the data in process to the permanent spreadsheet storage.
