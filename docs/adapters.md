# Adapters

Agent Board core is transport-neutral. Adapters can translate external events
into CLI/API calls and can post status notifications after core state commits.

The optional HTTP notification adapter expects:

- `AGENT_BOARD_ADAPTER_URL`: base URL for a service exposing `/reply` and
  `/edit_message`.
- `AGENT_BOARD_ADAPTER_TOKEN`: bearer token for that service.
- `AGENT_BOARD_ADAPTER_CHANNEL`: target channel or route id.
- `AGENT_BOARD_ADAPTER_ENV`: optional env file containing
  `AGENT_BOARD_ADAPTER_TOKEN`.

Adapters should not write directly to the SQLite database. They should call the
CLI or package APIs and let `agent_board.card_store` own consistency.
