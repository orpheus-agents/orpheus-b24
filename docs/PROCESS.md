# Process settings

Set `B24_LANGUAGE` to `en` (default) or `ru`. The process reads it once
at startup and rejects empty or unsupported values. This controls the
connector's replies, including help, status, errors and public ID requests.
The connector preserves the language of user input and agent output.

## Orpheus

Set `ORPHEUS_BASE_URL` to the server origin without `/api/v1`. Use HTTPS
outside a trusted private network. Set `ORPHEUS_API_KEY` to the project key.
Use Orpheus 0.28.0 or later. Each workflow needs an active profile, an active
account and a sandbox template that supports the profile's harness.

The public Go client validates each distinct pair once per pass, up to four pairs at a time. The whole
pass has a 30-second deadline. Each catalog response is limited to 1 MiB.
