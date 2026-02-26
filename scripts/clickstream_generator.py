"""
Clickstream Data Generator for Iceberg

Generates realistic clickstream events and loads them into Iceberg tables.
"""

import random
import time
import json
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from typing import List, Generator
import uuid


@dataclass
class ClickEvent:
    """Represents a single click event"""
    event_id: str
    user_id: str
    session_id: str
    timestamp: str
    event_type: str
    page_url: str
    referrer_url: str
    device_type: str
    browser: str
    os: str
    country: str
    city: str
    ip_address: str
    page_load_time_ms: int
    scroll_depth_percent: int
    time_on_page_seconds: int
    is_bounce: bool

    def to_dict(self):
        return asdict(self)

    def to_json(self):
        return json.dumps(self.to_dict())


class ClickstreamGenerator:
    """Generates realistic clickstream data"""

    DEVICE_TYPES = ["desktop", "mobile", "tablet"]
    BROWSERS = ["Chrome", "Firefox", "Safari", "Edge", "Opera"]
    OS_SYSTEMS = ["Windows", "macOS", "Linux", "iOS", "Android"]
    
    COUNTRIES = ["US", "UK", "CA", "AU", "DE", "FR", "JP", "IN", "BR", "MX"]
    US_CITIES = {
        "US": ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Seattle", "Denver"],
        "UK": ["London", "Manchester", "Birmingham", "Leeds", "Bristol"],
        "CA": ["Toronto", "Vancouver", "Montreal", "Calgary", "Ottawa"],
        "AU": ["Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide"],
    }
    
    PAGES = [
        "/",
        "/products",
        "/products/electronics",
        "/products/clothing",
        "/products/home",
        "/blog",
        "/blog/tech-trends",
        "/blog/lifestyle",
        "/about",
        "/contact",
        "/pricing",
        "/signup",
        "/checkout",
    ]
    
    EVENT_TYPES = ["page_view", "click", "scroll", "form_submit", "add_to_cart", "purchase"]

    def __init__(self, seed: int = None):
        if seed is not None:
            random.seed(seed)

    def generate_user_id(self) -> str:
        """Generate a user ID"""
        return f"user_{random.randint(1000, 50000)}"

    def generate_session_id(self, user_id: str) -> str:
        """Generate a session ID"""
        return f"session_{user_id}_{uuid.uuid4().hex[:8]}"

    def generate_ip_address(self) -> str:
        """Generate a random IP address"""
        return ".".join(str(random.randint(0, 255)) for _ in range(4))

    def generate_event(self, base_time: datetime) -> ClickEvent:
        """Generate a single click event"""
        user_id = self.generate_user_id()
        session_id = self.generate_session_id(user_id)
        country = random.choice(self.COUNTRIES)
        city = random.choice(self.US_CITIES.get(country, [country]))
        
        event_time = base_time + timedelta(seconds=random.randint(0, 86400))
        
        return ClickEvent(
            event_id=str(uuid.uuid4()),
            user_id=user_id,
            session_id=session_id,
            timestamp=event_time.isoformat(),
            event_type=random.choice(self.EVENT_TYPES),
            page_url=random.choice(self.PAGES),
            referrer_url=random.choice(self.PAGES + [""]),
            device_type=random.choice(self.DEVICE_TYPES),
            browser=random.choice(self.BROWSERS),
            os=random.choice(self.OS_SYSTEMS),
            country=country,
            city=city,
            ip_address=self.generate_ip_address(),
            page_load_time_ms=random.randint(500, 5000),
            scroll_depth_percent=random.randint(0, 100),
            time_on_page_seconds=random.randint(5, 600),
            is_bounce=random.random() < 0.3,
        )

    def generate_batch(self, num_events: int, base_date: datetime = None) -> List[ClickEvent]:
        """Generate a batch of events"""
        if base_date is None:
            base_date = datetime.now() - timedelta(days=1)
        
        events = []
        for _ in range(num_events):
            events.append(self.generate_event(base_date))
        return events

    def generate_stream(self, num_events: int, base_date: datetime = None) -> Generator[ClickEvent, None, None]:
        """Generate events as a stream (generator)"""
        if base_date is None:
            base_date = datetime.now() - timedelta(days=1)
        
        for _ in range(num_events):
            yield self.generate_event(base_date)


def generate_and_print_sample(num_events: int = 5):
    """Generate and print sample events"""
    generator = ClickstreamGenerator(seed=42)
    events = generator.generate_batch(num_events)
    
    print(f"\n{'='*80}")
    print(f"Generated {num_events} sample clickstream events")
    print(f"{'='*80}\n")
    
    for i, event in enumerate(events, 1):
        print(f"Event {i}:")
        print(json.dumps(event.to_dict(), indent=2))
        print()


if __name__ == "__main__":
    generate_and_print_sample(3)
