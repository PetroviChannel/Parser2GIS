
import asyncio
import json
import os
from typing import Any, Dict, List

import httpx
from dotenv import load_dotenv
from tqdm import tqdm

# Загрузка переменных окружения
load_dotenv()

# Константы
API_KEY = os.getenv("API_KEY")  # API ключ для 2GIS
BASE_URL = "https://catalog.api.2gis.com/3.0/items/geocode"
BATCH_SIZE = 100  # Уменьшаем размер партии для снижения нагрузки на API
TIMEOUT = 30.0  # Увеличиваем время ожидания до 30 секунд


async def fetch_address_data(client: httpx.AsyncClient, street: str, max_retries: int = 3) -> Dict[str, Any]:
    params = {
        "q": street,
        "fields": "items.point,items.geometry.hover",
        "key": API_KEY
    }

    for attempt in range(max_retries):
        try:
            response = await client.get(BASE_URL, params=params, timeout=TIMEOUT)
            return response.json()
        except httpx.ReadTimeout:
            if attempt < max_retries - 1:
                # Ждем перед повторной попыткой
                await asyncio.sleep(2 ** attempt)  # Экспоненциальная задержка
                continue
            else:
                # Если все попытки не удались, возвращаем пустой результат
                print(f"Timeout для адреса: {street} после {max_retries} попыток")
                return {}
        except Exception as e:
            print(f"Ошибка при запросе для {street}: {str(e)}")
            return {}

    return {}


async def parse_streets(streets: List[str], proxy_url: str = None) -> List[Dict]:
    results = []

    # Указываем таймаут для клиента
    timeout = httpx.Timeout(TIMEOUT)

    # Создаем клиент с прокси, если указан
    client_kwargs = {"timeout": timeout}
    if proxy_url:
        client_kwargs["proxy"] = proxy_url

    async with httpx.AsyncClient(**client_kwargs) as client:
        # Создаем список индексов для отслеживания прогресса
        total_batches = (len(streets) + BATCH_SIZE - 1) // BATCH_SIZE
        with tqdm(total=total_batches, desc="Обработка улиц") as pbar:
            for i in range(0, len(streets), BATCH_SIZE):
                batch = streets[i:i + BATCH_SIZE]
                tasks = [fetch_address_data(client, street) for street in batch]
                batch_results = await asyncio.gather(*tasks)

                for street, result in zip(batch, batch_results):
                    if result.get("result"):
                        for item in result["result"]["items"]:
                            geom = item.get("geometry",{})
                            results.append({
                                "street_mos": street,
                                "street_2gis": item.get("address_name"),
                                "id": item.get("id"),
                                "purpose_name": item.get("purpose_name"),
                                "geometry": geom.get("hover")
                            })

                # Обновляем прогресс-бар после обработки каждой партии
                pbar.update(1)

                # Добавляем небольшую задержку между партиями, чтобы не перегружать API
                await asyncio.sleep(1)

    return results


def save_to_dataframe(data: List[Dict]):
    import pandas as pd
    return pd.DataFrame(data)


async def process_addresses(addresses: List[str], proxy_url: str = None, save_to_csv: bool = True, csv_filename: str = "geocoded_addresses.csv"):
    try:
        # Запуск парсинга с обработкой ошибок
        data = await parse_streets(addresses, proxy_url)
        df = save_to_dataframe(data)
        print(f"Успешно обработано {len(df)} записей")

        # Сохранение результатов, если требуется
        if save_to_csv:
            df.to_csv(csv_filename, index=False)
            print(f"Результаты сохранены в файл {csv_filename}")

        return df
    except Exception as e:
        print(f"Произошла ошибка при обработке: {str(e)}")
        import traceback
        traceback.print_exc()
        return None
