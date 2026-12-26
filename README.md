# syl — Advanced Logs + Persistent Voice Presence

## Included
- Expanded event logs for member joins/leaves, message edits/deletes/bulk deletes, bans/unbans, role changes, channel changes, server setting changes, invites, and voice-state changes.
- Voice-state logs include channel movement, self/server mute and deafen, streaming, and camera toggles.
- Bot automatically joins the configured voice channel on startup and checks every 60 seconds to reconnect if disconnected or moved.
- Bot joins **self-deafened**. It does not record, transmit, or process voice audio.

## Voice channel configuration
The supplied channel link identifies:
- Guild: `1477545985277165679`
- Voice channel: `1584393483559633028`

Railway Variables:
- `VOICE_GUILD_ID=1477545985277165679`
- `VOICE_CHANNEL_ID=1584393483559633028`

The bot must be invited to that server and have **View Channel** and **Connect** permissions in the voice channel. It does not need Speak permission to remain self-deafened.

## Logging
Set `DEFAULT_LOG_CHANNEL_ID` to a private text channel ID where the bot has View Channel, Send Messages, and Embed Links. The bot also requires the relevant gateway intents enabled in the Discord Developer Portal; member and message-content intents are used by this bot.

## Railway
1. Upload the ZIP contents to the repository connected to Railway.
2. Set `DISCORD_TOKEN`, manager IDs, guild IDs, and the log channel ID in Railway Variables.
3. Mount a persistent Railway volume at `/data`.
4. Redeploy.

Never share your bot token. If it has been exposed, reset it in the Discord Developer Portal.
