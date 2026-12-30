"""
ДЗ: Асинхронное программирование
Сервис загрузки данных с DummyJSON:
- асинхронное получение данных (asyncio + aiohttp);
- асинхронная загрузка по категориям;
- пакетная обработка (разделение категорий на пакеты).
"""

import asyncio
import json

import aiohttp
from abc import ABC, abstractmethod


class Model(ABC):
    """Базовый класс модели с абстрактными методами (из первого ДЗ по Python)."""

    url = 'https://dummyjson.com/products'

    @abstractmethod
    async def download(self, categories):
        # Получает информацию с веб-сайта по массиву категорий
        pass

    @abstractmethod
    def to_dict(self, data):
        # Преобразует данные в словарь
        pass


class Loader(Model):
    """Наследник для работы с DummyJSON. Реализован как синглтон."""

    _instance = None
    _initialized = False

    def __new__(cls):
        # Паттерн синглтон: всегда возвращаем один и тот же объект
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        # Защита от повторной инициализации уже созданного объекта
        if not self._initialized:
            self._initialized = True

    @staticmethod
    def batch_split(items, batch_size=2):
        # Разделяет массив категорий на пакеты заданного размера
        return [items[i:i + batch_size] for i in range(0, len(items), batch_size)]

    async def _fetch_category(self, session, category):
        # Асинхронно запрашивает товары одной категории
        url = f"{self.url}/category/{category}"
        async with session.get(url) as response:
            data = await response.json()
            return data.get('products', [])

    async def download(self, categories, batch_size=2):
        # Асинхронно загружает данные по категориям пакетами
        all_products = []
        batches = self.batch_split(categories, batch_size)
        print(f"Категорий: {len(categories)}, пакетов: {len(batches)}")

        async with aiohttp.ClientSession() as session:
            for number, batch in enumerate(batches, start=1):
                # Внутри пакета категории грузятся одновременно (asyncio.gather)
                results = await asyncio.gather(
                    *(self._fetch_category(session, category) for category in batch)
                )
                for products in results:
                    all_products.extend(products)
                print(f"Пакет {number} обработан: {batch} "
                      f"(товаров загружено: {sum(len(r) for r in results)})")

        return all_products

    def to_dict(self, data):
        # Преобразует данные с сайта в список словарей
        return [product for product in data]


loader = Loader()
same_loader = Loader()

# Проверка синглтона: оба имени указывают на один объект
print("Синглтон работает:", loader is same_loader)


async def main():
    categories = [
        "beauty",
        "fragrances",
        "furniture",
        "groceries",
        "laptops",
        "smartphones",
    ]

    data = await loader.download(categories, batch_size=2)
    products = loader.to_dict(data)

    print(f"Всего загружено товаров: {len(products)}")
    if products:
        sample = products[0]
        print("Пример товара:", {k: sample.get(k) for k in ('id', 'title', 'category')})

    with open('products.json', 'w', encoding='utf-8') as f:
        json.dump(products, f, ensure_ascii=False, indent=2)
    print("Результат сохранён в products.json")


if __name__ == '__main__':
    asyncio.run(main())
