import asyncio

from crawler import HNCrawler
from logger import setup_logger

logger = setup_logger()


async def main() -> None:
    crawler = HNCrawler(interval_seconds=60, max_news=10)
    await crawler.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nПрограмма прервана пользователем")
