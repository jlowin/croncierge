"""Short-lived MCP client. Read one request, return its receipt and exit."""

import asyncio
import json
import os
import sys

from fastmcp import Client


async def main():
    request = json.load(sys.stdin)
    async with Client(sys.argv[1], auth=os.getenv("CRONCIERGE_TOKEN")) as caller:
        result = await caller.call_tool("create_clock", request)
        print(json.dumps(result.structured_content), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
