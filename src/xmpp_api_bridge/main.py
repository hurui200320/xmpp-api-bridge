"""Process entry point.

Placeholder until the real startup orchestration lands (single asyncio loop:
SQLite init, XMPP session, background TTL jobs, then uvicorn — see the design
chat, section 2.2).
"""


def main() -> None:
  print("hello world")


if __name__ == "__main__":
  main()
