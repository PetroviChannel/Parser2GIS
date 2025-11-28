import asyncio
import json
import os
from typing import Any, Dict, List, Union

import httpx
from dotenv import load_dotenv
from tqdm import tqdm

# Загрузка переменных окружения
load_dotenv()

# Константы
API_KEY = os.getenv("API_KEY")  # API ключ для 2GIS
BASE_URL = "https://catalog.api.2gis.com/3.0/items/geocode"
BATCH_SIZE = 100
TIMEOUT = 30.0


def point_to_lon_lat(point: Any) -> Union[None, tuple]:
    """
    Преобразует вход (shapely Point или строка WKT) в (lon, lat).
    Ожидается формат POINT (lon lat).
    """
    # shapely Point
    if hasattr(point, "x") and hasattr(point, "y"):
        return float(point.x), float(point.y)

    # строка WKT
    if isinstance(point, str):
        s = point.strip()
        # ожидаем "POINT (lon lat)"
        if s.upper().startswith("POINT"):
            s = s[s.find("(") + 1 : s.find(")")]
            parts = s.replace(",", " ").split()
            if len(parts) >= 2:
                lon, lat = map(float, parts[:2])
                return lon, lat
    return None


async def fetch_point_data(
    client: httpx.AsyncClient, lon: float, lat: float, max_retries: int = 3
) -> Dict[str, Any]:
    params = {
        "lon": lon,
        "lat": lat,
        "fields": "items.point,items.geometry.hover,items.address,items.adm_div",
        "key": API_KEY,
    }

    for attempt in range(max_retries):
        try:
            response = await client.get(BASE_URL, params=params, timeout=TIMEOUT)
            return response.json()
        except httpx.ReadTimeout:
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
                continue
            else:
                print(f"Timeout для точки: lon={lon}, lat={lat} после {max_retries} попыток")
                return {}
        except Exception as e:
            print(f"Ошибка при запросе для точки lon={lon}, lat={lat}: {str(e)}")
            return {}

    return {}


async def parse_points(points_dict: Dict[str, List[Any]], proxy_url: str = None) -> List[Dict]:
    streets = points_dict["street_mos"]
    points = points_dict["Centroid"]

    results = []

    timeout = httpx.Timeout(TIMEOUT)

    client_kwargs = {"timeout": timeout}
    if proxy_url:
        client_kwargs["proxy"] = proxy_url

    async with httpx.AsyncClient(**client_kwargs) as client:
        total_batches = (len(points) + BATCH_SIZE - 1) // BATCH_SIZE
        with tqdm(total=total_batches, desc="Обработка точек") as pbar:
            for i in range(0, len(points), BATCH_SIZE):
                batch_points = points[i : i + BATCH_SIZE]
                batch_streets = streets[i : i + BATCH_SIZE]

                # координаты
                coords_batch = []
                for p in batch_points:
                    coord = point_to_lon_lat(p)
                    if coord is None:
                        print(f"Некорректная геометрия: {p}")
                        coords_batch.append(None)
                    else:
                        coords_batch.append(coord)

                tasks = []
                for coord in coords_batch:
                    if coord is None:
                        tasks.append(asyncio.sleep(0, result={}))
                    else:
                        lon, lat = coord
                        tasks.append(fetch_point_data(client, lon, lat))

                batch_results = await asyncio.gather(*tasks)

                for street_src, point_obj, coord, result in zip(
                    batch_streets, batch_points, coords_batch, batch_results
                ):
                    # WKT точки
                    if coord is None:
                        point_wkt = str(point_obj)
                    else:
                        lon, lat = coord
                        point_wkt = f"POINT ({lon} {lat})"

                    # если 2ГИС что‑то нашёл
                    if result.get("result") and result["result"]["items"]:
                        item = result["result"]["items"][0]
                        geom = item.get("geometry", {})

                        results.append(
                            {
                                "street_mos": street_src,               # исходный адрес для этой точки
                                "street_2gis": item.get("address_name"),
                                "id": item.get("id"),
                                "purpose_name": item.get("purpose_name"),
                                "geometry": geom.get("hover"),
                                "point": point_wkt,
                            }
                        )
                    else:
                        # если ничего не нашли, всё равно возвращаем связку адрес + точка
                        results.append(
                            {
                                "street_mos": street_src,
                                "street_2gis": None,
                                "id": None,
                                "purpose_name": None,
                                "geometry": None,
                                "point": point_wkt,
                            }
                        )

                pbar.update(1)
                await asyncio.sleep(1)

    return results



def save_to_dataframe(data: List[Dict]):
    import pandas as pd

    return pd.DataFrame(data)


async def process_points(
    points_dict: Dict[str, List[Any]],
    proxy_url: str = None,
    save_to_csv: bool = True,
    csv_filename: str = "geocoded_points.csv",
):
    try:
        data = await parse_points(points_dict, proxy_url)
        df = save_to_dataframe(data)
        print(f"Успешно обработано {len(df)} записей")

        if save_to_csv:
            df.to_csv(csv_filename, index=False)
            print(f"Результаты сохранены в файл {csv_filename}")

        return df
    except Exception as e:
        print(f"Произошла ошибка при обработке: {str(e)}")
        import traceback
        traceback.print_exc()
        return None
