# syl — Advanced Security Build

Railway deployment for the existing syl bot.

## Upgrades
- Weighted anti-nuke scoring: destructive actions carry more risk points than routine setup.
- Watches channel/role deletion, dangerous role permission grants, member role grants, webhook activity, bans/kicks, integrations, guild changes and overwrite changes.
- Per-actor rolling risk window and response cooldown.
- Trusted users and whitelisted roles are excluded from anti-nuke scoring.
- `/security incidents` reviews recent security events.
- `/security allowbot` approves a bot ID.
- Security status reports additional required permissions.

## Controls
- `.antinuke on` enables level 3.
- `.antinuke off` disables audit-based anti-nuke.
- `/security configure` sets level (0–4) and response mode.
- `/security status` checks bot permissions.
- `/security incidents` displays recent audit events.
- `/security trust` manages trusted administrators.
- `.whitelist add @role` trusts members with that role.
- `.allowbot BOT_ID` or `/security allowbot` pre-approves a bot.

Levels use weighted risk points in a 25-second window:
- Level 1: 12 points
- Level 2: 9 points
- Level 3: 6 points
- Level 4: 4 points

Modes:
- `monitor`: log only
- `contain`: remove manageable dangerous roles
- `kick`: kick the actor
- `ban`: remove dangerous roles then ban the actor

Start with `monitor` or `contain` while testing. Discord role hierarchy still applies: put the bot role above roles it must manage. The bot needs View Audit Log, Manage Roles, Manage Channels, Kick Members and/or Ban Members for the selected response.

## Railway
Upload the ZIP contents to your GitHub repository connected to Railway. Set `DISCORD_TOKEN`, `MANAGER_ID`, `MANAGER_IDS`, guild and channel/role IDs in Railway Variables. Mount a persistent volume at `/data` so SQLite data survives redeploys.

Never share your bot token. If it has been exposed, reset it in the Discord Developer Portal.
