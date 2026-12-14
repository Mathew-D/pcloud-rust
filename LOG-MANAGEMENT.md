# Log Management Guide

This guide covers log configuration and rotation for `pcloudrs`.

## Log Files

`pcloudrs` supports two types of logs:

1. **Debug Log** - Operational information, errors, and debug messages
   - Default location: `~/.pcloud/debug.log`
   - Configure with: `--log-path` and `--log-level`

2. **Filesystem Events Log** - Clean log of file/folder operations only
   - Disabled by default
   - Enable with: `--fs-event-log`

## Log Configuration

### Log Level

Control verbosity with `--log-level`:

```bash
# Errors only
pcloudrs -u user@example.com -d --log-level ERROR

# Normal operation (default)
pcloudrs -u user@example.com -d --log-level INFO

# Detailed debugging
pcloudrs -u user@example.com -d --log-level DEBUG

# Disable logging
pcloudrs -u user@example.com -d --log-level NONE
```

Available levels: `NONE`, `ERROR`, `WARNING`, `INFO`, `NOTICE`, `DEBUG`

### Custom Log Path

```bash
# System-wide log
pcloudrs -u user@example.com -d --log-path /var/log/pcloudrs.log

# Custom user location
pcloudrs -u user@example.com -d --log-path ~/logs/pcloud.log
```

### Filesystem Events Log

Enable a separate log containing only filesystem events:

```bash
pcloudrs -u user@example.com -d --fs-event-log ~/.pcloud/fs-events.log
```

Event format: `<unix_timestamp> <EVENT_TYPE> <path>`

Logged events: `CREATE`, `MKDIR`, `UNLINK`, `RMDIR`, `RENAME` (logged as
`old -> new`).

Example events:
```
1763008263 CREATE /tmp/newfile.txt
1763008307 RENAME /tmp/test2 -> /tmp/test3
1763008485 UNLINK /tmp/xxx
1763008510 RMDIR /tmp/olddir
```

## Log Rotation

### System-Wide (with logrotate)

Install the provided configuration:

```bash
sudo cp pcloudrs.logrotate /etc/logrotate.d/pcloudrs
```

This rotates logs daily, keeps 7 days of history, and compresses old logs.

### User-Specific Rotation

Create `~/.logrotate.conf`:

```
/home/username/.pcloud/debug.log /home/username/.pcloud/fs-events.log {
    weekly
    rotate 4
    compress
    missingok
    notifempty
    create 0600 username username
    maxsize 50M
    postrotate
        pkill -USR2 -u username pcloudrs 2>/dev/null || true
    endscript
}
```

Add to crontab:

```bash
crontab -e
# Add this line:
0 2 * * * /usr/sbin/logrotate -s ~/.logrotate.state ~/.logrotate.conf
```

### Manual Rotation

```bash
# Move current logs
mv ~/.pcloud/debug.log ~/.pcloud/debug.log.old
mv ~/.pcloud/fs-events.log ~/.pcloud/fs-events.log.old

# Signal pcloudrs to reopen logs (both debug.log and fs-events.log)
pkill -SIGUSR2 pcloudrs
```

## Cache Management

Configure cache size in GB (bare daemon default: 1GB; the tray/GUI config
defaults to 5GB):

```bash
# Set to 10GB
pcloudrs -u user@example.com -d --cache-size 10

# Set to 1GB for limited storage
pcloudrs -u user@example.com -d --cache-size 1
```

The FUSE cache lives in `~/.pcloud/Cache/fs/`. When it exceeds the configured
size, `pcloudrs` evicts the least-recently-used cached files down to ~90% of
the limit (checked at most once a minute; files with open handles are never
evicted). Stale temporary files from interrupted writes are removed after
one day. `0` disables the limit.

Check cache usage:

```bash
du -sh ~/.pcloud/Cache
```

Cache is stored in `~/.pcloud/Cache/` and managed automatically by `pcloudrs`.
