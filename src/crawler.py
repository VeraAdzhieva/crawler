import asyncio
import json
import os
from datetime import datetime
from typing import Any
from urllib.parse import urljoin

import aiohttp
from aiohttp import ClientSession
from lxml import html as lxml_html

from logger import setup_logger

logger = setup_logger()


class HNCrawler:
    def __init__(
        self, interval_seconds: int = 60, max_news: int = 30, request_timeout: int = 60
    ):
        self.interval = interval_seconds
        self.max_news = max_news
        self.base_url = "https://news.ycombinator.com"
        self.output_dir = "hn_data"
        self.running = True
        self.request_timeout = request_timeout
        os.makedirs(self.output_dir, exist_ok=True)

    def save_news(self, news_data: list[dict[Any, Any] | BaseException]) -> None:
        """Сохранение данных в JSON файл"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = os.path.join(self.output_dir, f"hn_crawl_{timestamp}.json")

        try:
            with open(filename, "w", encoding="utf-8") as f:
                json.dump(news_data, f, ensure_ascii=False, indent=2)
            logger.info(f"Сохранено {len(news_data)} новостей в {filename}")
        except Exception as e:
            logger.error(f"Ошибка сохранения файла: {e}")

    async def parse_comments(
        self, session: ClientSession, news_id: str | None
    ) -> list[str]:
        """Парсинг страницы комментариев с использованием lxml"""
        if not news_id:
            return []

        comments_url = f"{self.base_url}/item?id={news_id}"

        html_content = await self.fetch_page(session, comments_url)
        if not html_content:
            return []

        try:
            tree = lxml_html.fromstring(html_content)
        except Exception as e:
            logger.error(f"Ошибка парсинга HTML для новости {news_id}: {e}")
            return []

        links = set()

        all_hrefs = tree.xpath("//a[@href]/@href")

        for href in all_hrefs:
            if not href or href.startswith("#") or href.startswith("item?id="):
                continue

            absolute_url = urljoin(self.base_url, href)
            links.add(absolute_url)

        return list(links)

    async def crawl_news_item(self, session: ClientSession, news: dict) -> dict:
        """Обработка одной новости с парсингом комментариев"""
        comment_links = []

        if news.get("news_id"):
            comment_links = await self.parse_comments(session, news["news_id"])

        news["comment_links"] = comment_links
        news["comment_links_count"] = len(comment_links)

        return news

    async def fetch_page(self, session: ClientSession, url: str) -> str | None:
        """Получение содержимого страницы"""
        try:
            async with session.get(url) as response:
                response.raise_for_status()
                return await response.text()
        except asyncio.TimeoutError:
            logger.error(f"Таймаут загрузки {url}")
            return None
        except Exception as e:
            logger.error(f"Ошибка загрузки {url}: {e}")
            return None

    async def parse_top_news(self, session: ClientSession) -> list[dict]:
        """Парсинг новостей"""
        html_content = await self.fetch_page(session, self.base_url)
        if not html_content:
            return []

        try:
            tree = lxml_html.fromstring(html_content)
        except Exception as e:
            logger.error(f"Ошибка парсинга главной страницы: {e}")
            return []

        news_list = []

        title_elements = tree.xpath('//span[@class="titleline"]')

        for elem in title_elements[: self.max_news]:
            link = elem.xpath(".//a")
            if not link:
                continue

            link = link[0]
            title = link.text_content().strip()
            url = link.get("href", "")

            news_id = None
            age_link = elem.xpath('../../following-sibling::tr//a[@class="age"]/@href')
            if age_link:
                news_id = age_link[0].split("id=")[-1]

            news_list.append({"title": title, "url": url, "news_id": news_id})

        return news_list

    async def run_crawl(self, session: ClientSession) -> None:
        """Один цикл краулинга: парсинг топа новостей и их обсуждений"""

        top_news = await self.parse_top_news(session)
        logger.info(f"Найдено {len(top_news)} новостей")

        if not top_news:
            logger.warning("Нет списка новостей")
            return

        tasks = [self.crawl_news_item(session, news) for news in top_news]
        enriched_news = await asyncio.gather(*tasks, return_exceptions=True)

        valid_news = []
        for news in enriched_news:
            if isinstance(news, Exception):
                logger.error(f"Ошибка обработки новости: {news}")
            else:
                valid_news.append(news)

        if valid_news:
            await asyncio.to_thread(self.save_news, valid_news)

    async def run(self) -> None:
        """Запуск краулера"""
        logger.info("Краулер запущен")

        timeout = aiohttp.ClientTimeout(total=self.request_timeout)
        connector = aiohttp.TCPConnector(limit=10, limit_per_host=5)

        async with aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
            headers={"User-Agent": "HN-Crawler/1.0"},
        ) as session:
            try:
                while self.running:
                    await self.run_crawl(session)

                    for _ in range(self.interval):
                        if not self.running:
                            break
                        await asyncio.sleep(1)
            except Exception:
                logger.error("Ошибка в цикле краулинга", exc_info=True)
            finally:
                logger.info("Завершение")
