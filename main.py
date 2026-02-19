import asyncio
import logging
from datetime import datetime
from aiohttp import ClientSession, ClientError
from more_itertools import chunked
from sqlalchemy import Column, Integer, String, Text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import declarative_base, sessionmaker

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

PG_DSN = 'postgresql+asyncpg://postgres:postgres@127.0.0.1:5431/async'
engine = create_async_engine(PG_DSN, echo=False)
Base = declarative_base()
Session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

class PersonModel(Base):
    __tablename__ = 'people'
    id = Column(Integer, primary_key=True)
    person_id = Column(String, unique=True, nullable=False)
    birth_year = Column(String)
    eye_color = Column(String)
    gender = Column(String)
    hair_color = Column(String)
    mass = Column(String)
    name = Column(String)
    skin_color = Column(String)
    homeworld = Column(String)
    films = Column(Text)
    species = Column(Text)
    starships = Column(Text)
    vehicles = Column(Text)

BASE_URL = 'https://www.swapi.tech/api'
CHUNK_SIZE = 10
MAX_CONCURRENT = 10
RETRY_ATTEMPTS = 3
RETRY_DELAY = 2

cache = {
    'planets': {},
    'films': {},
    'species': {},
    'starships': {},
    'vehicles': {}
}

async def fetch_name(session: ClientSession, url: str, cache_dict: dict, name_key: str) -> str:

    if not url:
        return ""
    if url in cache_dict:
        return cache_dict[url]

    for attempt in range(RETRY_ATTEMPTS):
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    # Извлечение названия в зависимости от типа
                    if name_key == 'films':
                        name = data['result']['properties']['title']
                    else:
                        name = data['result']['properties']['name']
                    cache_dict[url] = name
                    return name
                elif resp.status == 404:
                    cache_dict[url] = ""
                    return ""
                else:
                    if attempt < RETRY_ATTEMPTS - 1:
                        await asyncio.sleep(RETRY_DELAY ** attempt)
                        continue
                    cache_dict[url] = ""
                    return ""
        except (ClientError, asyncio.TimeoutError):
            if attempt < RETRY_ATTEMPTS - 1:
                await asyncio.sleep(RETRY_DELAY ** attempt)
            else:
                cache_dict[url] = ""
                return ""
    cache_dict[url] = ""
    return ""

async def get_total_people(session: ClientSession) -> int:
    async with session.get(f'{BASE_URL}/people') as resp:
        data = await resp.json()
        return data['total_records']

async def get_person(person_id: int, session: ClientSession, semaphore: asyncio.Semaphore):
    logger.info(f"Загрузка {person_id}")
    url = f'{BASE_URL}/people/{person_id}'

    for attempt in range(RETRY_ATTEMPTS):
        try:
            async with semaphore:
                async with session.get(url) as resp:
                    if resp.status == 404:
                        return None
                    if resp.status != 200:
                        if attempt < RETRY_ATTEMPTS - 1:
                            await asyncio.sleep(RETRY_DELAY ** attempt)
                            continue
                        return None

                    data = await resp.json()
                    props = data['result']['properties']
                    uid = data['result']['uid']

                    homeworld_name = await fetch_name(
                        session, props.get('homeworld'), cache['planets'], 'planets'
                    )

                    films = await asyncio.gather(*[
                        fetch_name(session, url, cache['films'], 'films')
                        for url in props.get('films', [])
                    ])
                    species = await asyncio.gather(*[
                        fetch_name(session, url, cache['species'], 'species')
                        for url in props.get('species', [])
                    ])
                    starships = await asyncio.gather(*[
                        fetch_name(session, url, cache['starships'], 'starships')
                        for url in props.get('starships', [])
                    ])
                    vehicles = await asyncio.gather(*[
                        fetch_name(session, url, cache['vehicles'], 'vehicles')
                        for url in props.get('vehicles', [])
                    ])

                    return {
                        'person_id': uid,
                        'birth_year': props.get('birth_year'),
                        'eye_color': props.get('eye_color'),
                        'gender': props.get('gender'),
                        'hair_color': props.get('hair_color'),
                        'mass': props.get('mass'),
                        'name': props.get('name'),
                        'skin_color': props.get('skin_color'),
                        'homeworld': homeworld_name,
                        'films': ', '.join(f for f in films if f),
                        'species': ', '.join(s for s in species if s),
                        'starships': ', '.join(s for s in starships if s),
                        'vehicles': ', '.join(v for v in vehicles if v),
                    }
        except Exception as e:
            logger.error(f"Ошибка {person_id}: {e}")
            if attempt < RETRY_ATTEMPTS - 1:
                await asyncio.sleep(RETRY_DELAY ** attempt)
            else:
                return None
    return None

async def insert_people(people_chunk):
    if not people_chunk:
        return
    async with Session() as session:
        session.add_all([PersonModel(**data) for data in people_chunk])
        await session.commit()
        logger.info(f"Вставлено {len(people_chunk)}")

async def get_people(total: int):
    semaphore = asyncio.Semaphore(MAX_CONCURRENT)
    async with ClientSession() as session:
        for id_chunk in chunked(range(1, total + 1), CHUNK_SIZE):
            tasks = [get_person(i, session, semaphore) for i in id_chunk]
            results = await asyncio.gather(*tasks)
            valid = [r for r in results if r]
            if valid:
                await insert_people(valid)

async def main():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
        logger.info("Таблицы созданы")

    async with ClientSession() as session:
        total = await get_total_people(session)
        logger.info(f"Всего персонажей: {total}")
        await get_people(total)

if __name__ == '__main__':
    start = datetime.now()
    asyncio.run(main())
    logger.info(f"Время: {datetime.now() - start}")