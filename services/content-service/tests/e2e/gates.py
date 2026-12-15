"""In-memory barriers used only by the isolated acceptance fixture."""

import asyncio


class GateRegistry:
    """Block a named test boundary only when explicitly armed for an identity."""

    def __init__(self) -> None:
        self._gates: dict[tuple[str, str], tuple[asyncio.Event, asyncio.Event]] = {}

    def arm(self, stage: str, identity: str) -> None:
        key = (stage, identity)
        if key in self._gates:
            raise ValueError("Gate already armed")
        self._gates[key] = (asyncio.Event(), asyncio.Event())

    async def hit(self, stage: str, identity: str) -> None:
        gate = self._gates.get((stage, identity))
        if gate is not None:
            reached, release = gate
            reached.set()
            await release.wait()

    async def reached(self, stage: str, identity: str) -> None:
        await self._gates[(stage, identity)][0].wait()

    def release(self, stage: str, identity: str) -> None:
        self._gates[(stage, identity)][1].set()
