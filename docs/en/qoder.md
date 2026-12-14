# Qoder SDK daemon

Use `qoder` with stable qodercli 1.1.81 or later in the 1.x series. Each session owns a daemon v2 process. Require both daemon capabilities, a matching native UUID, the default permission mode and successful settings readback. Only local CLI sign-in is supported. Private handshake responses stay out of the event stream.

The adapter supports text while idle, resume, permission requests, tool events and interruption. Only explicit auto can approve an ordinary tool request automatically. Unattended denies requests. Fork, steering, MCP injection, model overrides, system instructions, skills, additional credentials, configuration exclusion and structured output are unavailable. The real CLI test checks signed-out startup. Turn handling uses a simulated subprocess.
