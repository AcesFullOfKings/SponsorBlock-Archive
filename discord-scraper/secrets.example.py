# Copy to secrets.py (which git ignores) and fill in.

# Discord bot token for DiscordChatExporter, without the "Bot " prefix.
# The bot needs the MESSAGE_CONTENT privileged intent (Developer Portal ->
# Bot -> Message Content Intent), or Discord returns messages with no text.
DISCORD_TOKEN = "YOUR_TOKEN_HERE"

# SSH target that has the WhiteBox NAS mounted, used by daily_publish.py.
PUBLISH_HOST = "user@host"
