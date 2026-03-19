import asyncio
import json
from typing import AsyncGenerator, Dict


async def tail_file(path: str) -> AsyncGenerator[str, None]:
    """Async generator that yields new lines from a file as they appear."""
    with open(path, 'r') as file:
        file.seek(0, 2)  # Go to end of file
        
        while True:
            line = file.readline()
            if line:
                yield line.rstrip('\n')
            else:
                await asyncio.sleep(0.1)


def parse_log_line(line: str) -> Dict[str, Any]:
    """Parse a log line as JSON, fallback to raw format."""
    try:
        return json.loads(line)
    except (json.JSONDecodeError, TypeError):
        return {'raw': line, 'level': 'unknown'}
