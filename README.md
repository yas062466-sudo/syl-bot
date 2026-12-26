# syl — Railway deployment

## Included fixes

- Fixed `/status` hybrid-command responses: after an interaction is deferred, the command now replies through `Context.send` instead of trying to access `Context.followup`.
- Fixed permission checks for hybrid and prefix commands by resolving the caller's actual channel permissions.
- Added useful error replies for prefix commands and clearer slash-command error messages.
- Fixed anti-link so `.antilink invites` and `.antilink on` work even when anti-spam is disabled.
- Made `.antiraid on/off` produce join-surge alerts, and made `.raidmode on [10m]` apply temporary stricter spam/invite filtering.
- Kept the existing ticket, moderation, security, logging, status and voice features.
- Kept the self-deafened voice connection watchdog and reconnect logic.

## Railway setup

1. Upload these files to the root of your GitHub repository, replacing the previous versions.
2. In Railway, set the variables from `.env.example`. Keep your existing values where they are already correct.
3. Set `DISCORD_TOKEN` to your bot token in Railway Variables. Do not put the real token in GitHub or share it.
4. Confirm `TARGET_GUILD_ID` is the server where you want the bot commands and management features to run.
5. Mount a Railway Volume at `/data` because `DATA_DIR=/data` stores the SQLite database and configuration backups.
6. Redeploy. The bot syncs its slash commands to `TARGET_GUILD_ID` on startup; `.sync` can force a resync from that server.

## Required Discord settings and permissions

Enable **Server Members Intent** and **Message Content Intent** in the Discord Developer Portal. Invite the bot with the `bot` and `applications.commands` scopes.

Grant the permissions the features you use: View Channels, Send Messages, Embed Links, Read Message History, Manage Messages, Manage Channels, Manage Roles, View Audit Log, Kick Members, Ban Members, Moderate Members, Manage Webhooks, and Connect to the configured voice channel. Its role must be above roles it needs to manage.

## Voice channel

`VOICE_GUILD_ID` and `VOICE_CHANNEL_ID` point to the server and voice channel where the bot should stay. The bot must be a member of that server and have View Channel + Connect there. It joins self-deafened; it does not record or process voice audio. It reconnects while the Railway process is running, but cannot stay connected while the service is stopped or offline.

## Command examples

- `.status` — show current status
- `.status playing online Fortnite` — set activity and status
- `.antilink invites` — block Discord invite links independently of anti-spam
- `.antilink on` — block invite links and ordinary URLs
- `.antispam on` / `.antispam off` — toggle anti-spam filtering
- `.antiraid on` / `.antiraid off` — toggle join-surge alerts
- `.raidmode on 10m` / `.raidmode off` — enable/disable temporary stricter filtering
- `.sync` — sync slash commands in the configured target server

Prefix commands use `.` or `!`. Slash commands are synced to `TARGET_GUILD_ID` only.
