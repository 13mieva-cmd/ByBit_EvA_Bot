"""Compatibility entry point for the existing Railway start command."""
import asyncio

from inflow_scanner_v4_full import main


if __name__ == "__main__":
    asyncio.run(main())
