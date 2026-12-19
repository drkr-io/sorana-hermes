"""When the assistant may ring the user unasked.

Outside the configured hours a call needs the user's explicit request for a
call at that time (a wake-up call, "ring me at 7").
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class RingHours:
    start: time
    end: time
    zone: ZoneInfo

    @classmethod
    def parse(cls, start: str, end: str, zone: str) -> RingHours:
        """From "HH:MM" bounds and an IANA zone name; raises ValueError."""
        return cls(time.fromisoformat(start), time.fromisoformat(end), ZoneInfo(zone))

    def allows(self, local: time) -> bool:
        if self.start <= self.end:
            return self.start <= local < self.end
        return local >= self.start or local < self.end  # hours that span midnight

    def refusal(self, now: datetime, user_request: str = "") -> str | None:
        """Why ringing at ``now`` (aware) is refused, or None when it is allowed."""
        local = now.astimezone(self.zone)
        if user_request.strip() or self.allows(local.time()):
            return None
        return (
            f"Not ringing: it is {local:%H:%M} in {self.zone.key}, outside ring hours "
            f"({self.start:%H:%M}-{self.end:%H:%M}). A call outside them needs the user's explicit "
            "request for a call at this time (e.g. a wake-up call); send a message in the chat instead."
        )
