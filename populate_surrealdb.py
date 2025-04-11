#!/usr/bin/env python3
import requests
import gzip
import os
import asyncio
from surrealdb import AsyncSurreal, RecordID

# URLs for data download
NAME_BASICS_URL = 'https://datasets.imdbws.com/name.basics.tsv.gz'
TITLE_BASICS_URL = 'https://datasets.imdbws.com/title.basics.tsv.gz'
TITLE_PRINCIPALS_URL = 'https://datasets.imdbws.com/title.principals.tsv.gz'
TITLE_RATINGS_URL = 'https://datasets.imdbws.com/title.ratings.tsv.gz'

# SurrealDB connection details
SURREALDB_HOST = os.getenv('SURREALDB_HOST', 'localhost')
SURREALDB_PORT = os.getenv('SURREALDB_PORT', '8000')
SURREALDB_USER = os.getenv('SURREALDB_USER', 'root')
SURREALDB_PASS = os.getenv('SURREALDB_PASS', 'root')
SURREALDB_NS = os.getenv('SURREALDB_NS', 'imdb')
SURREALDB_DB = os.getenv('SURREALDB_DB', 'dataset')

DEFAULT_BATCH_SIZE = 5000

def download_or_open(url: str, filename: str, verbose=False):
    if not os.path.exists(filename):
        if verbose:
            print(f'Downloading {url} to {filename}...', end='', flush=True)
        # Open the file for writing in binary mode
        with open(filename, 'wb') as f:
            # Stream the download
            response = requests.get(url, stream=True)
            # Check if the request was successful
            response.raise_for_status()
            # Write data in chunks to minimize memory usage
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        if verbose:
            print('Done')
    else:
        if verbose:
            print(f'Using existing file {filename}')
    # Open the file for reading in binary mode
    return open(filename, 'rb')

async def create_schema(db):
    # Define schemas and relationships
    await db.query("""
    DEFINE TABLE name SCHEMAFULL;
    DEFINE FIELD primaryName ON name TYPE string;
    DEFINE FIELD birthYear ON name TYPE string | null DEFAULT null;
    DEFINE FIELD deathYear ON name TYPE string | null DEFAULT null;
    DEFINE FIELD primaryProfession ON name TYPE string | null DEFAULT null;
    DEFINE FIELD knownForTitles ON name TYPE string | null DEFAULT null;

    DEFINE TABLE title SCHEMAFULL;
    DEFINE FIELD titleType ON title TYPE string | null DEFAULT null;
    DEFINE FIELD primaryTitle ON title TYPE string;
    DEFINE FIELD originalTitle ON title TYPE string | null DEFAULT null;
    DEFINE FIELD isAdult ON title TYPE int DEFAULT 0;
    DEFINE FIELD startYear ON title TYPE string | null DEFAULT null;
    DEFINE FIELD endYear ON title TYPE string | null DEFAULT null;
    DEFINE FIELD runtimeMinutes ON title TYPE string | null DEFAULT null;
    DEFINE FIELD genres ON title TYPE string | null DEFAULT null;
    DEFINE FIELD numVotes ON title TYPE int DEFAULT 0;
    DEFINE FIELD averageRating ON title TYPE float DEFAULT 0.0;

    DEFINE TABLE worked SCHEMAFULL TYPE RELATION IN name OUT title;
    DEFINE FIELD out ON worked TYPE record<title>;
    DEFINE FIELD in ON worked TYPE record<name>;
    DEFINE FIELD ordering ON worked TYPE int;
    DEFINE FIELD category ON worked TYPE string | null DEFAULT null;
    DEFINE FIELD job ON worked TYPE string | null DEFAULT null;
    DEFINE FIELD characters ON worked TYPE any DEFAULT null;
    """)

async def create_indices(db):
    # Define schemas and relationships
    await db.query("""
    DEFINE ANALYZER search_analyzer TOKENIZERS class FILTERS lowercase, ascii, edgengram(2, 5); 
    DEFINE INDEX name_index ON TABLE name FIELDS primaryName SEARCH ANALYZER search_analyzer;
    DEFINE INDEX title_index ON TABLE title FIELDS primaryTitle SEARCH ANALYZER search_analyzer;
    
    DEFINE INDEX title_votes_idx ON title FIELDS numVotes;
    """)

async def load_names(db, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    print('Counting names to insert...')
    with gzip.open(download_or_open(NAME_BASICS_URL, 'name.basics.tsv.gz', verbose=verbose), 'rt') as f:
        total = 0
        for _ in f:
            total += 1
    print(f'Done counting. Will insert {total} names.')

    skip_count = (await db.query('SELECT count() FROM name GROUP ALL'))[0]['count']

    with gzip.open(download_or_open(NAME_BASICS_URL, 'name.basics.tsv.gz'), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading names into database...')
        
        count = 0
        records = []
        for line in f:
            nconst, primaryName, birthYear, deathYear, primaryProfession, knownForTitles = line.strip().split('\t')
            
            # Replace "\\N" with None for SurrealDB
            if birthYear == "\\N":
                birthYear = None
            if deathYear == "\\N":
                deathYear = None
            if primaryProfession == "\\N":
                primaryProfession = None
            if knownForTitles == "\\N":
                knownForTitles = None
                
            count += 1

            if count > skip_count:
                record = {
                    "id": RecordID('name', nconst),
                    "primaryName": primaryName,
                    "birthYear": birthYear,
                    "deathYear": deathYear,
                    "primaryProfession": primaryProfession,
                    "knownForTitles": knownForTitles
                }
                records.append(record)
            
            if len(records) >= batch_size:
                await db.insert('name', records)
                records = []
                if verbose and count % 10000 == 0:
                    percent = 100.0 * count / total
                    print(f"\rLoaded {count} names ({percent:.1f}%)...", end='', flush=True)
                
        # Insert any remaining records
        if records:
            await db.insert('name', records)
        
        if verbose:
            print(f"\rLoaded {count} names. Done")


async def load_titles(db, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    print('Counting titles to insert...')
    with gzip.open(download_or_open(TITLE_BASICS_URL, 'title.basics.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        total = 0
        for _ in f:
            total += 1
    print(f'Done counting. Will insert {total} titles.')

    skip_count = (await db.query('SELECT count() FROM title GROUP ALL'))[0]['count']

    with gzip.open(download_or_open(TITLE_BASICS_URL, 'title.basics.tsv.gz'), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading titles into database...')
        
        count = 0
        records = []
        for line in f:
            tconst, titleType, primaryTitle, originalTitle, isAdult, startYear, endYear, runtimeMinutes, genres = line.strip().split('\t')
            
            # Replace "\\N" with None for SurrealDB
            if titleType == "\\N":
                titleType = None
            if primaryTitle == "\\N":
                primaryTitle = None
            if originalTitle == "\\N":
                originalTitle = None
            if startYear == "\\N":
                startYear = None
            if endYear == "\\N":
                endYear = None
            if runtimeMinutes == "\\N":
                runtimeMinutes = None
            if genres == "\\N":
                genres = None
                

            count += 1

            if count > skip_count:
                record = {
                    "id": RecordID('title', tconst),
                    "titleType": titleType,
                    "primaryTitle": primaryTitle,
                    "originalTitle": originalTitle,
                    "isAdult": int(isAdult),
                    "startYear": startYear,
                    "endYear": endYear,
                    "runtimeMinutes": runtimeMinutes,
                    "genres": genres,
                    "numVotes": 0,
                    "averageRating": 0.0
                }
                records.append(record)
            
            if len(records) >= batch_size:
                await db.insert('title', records)
                count += len(records)
                records = []
                if verbose and count % 10000 == 0:
                    percent = 100.0 * count / total
                    print(f"\rLoaded {count} titles ({percent:.1f}%)...", end='', flush=True)
                
        # Insert any remaining records
        if records:
            await db.insert('title', records)
        
        if verbose:
            print(f"\rLoaded {count} titles. Done")


async def load_principals(db, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    print('Counting principals ("worked" relations) to insert...')
    with gzip.open(download_or_open(TITLE_PRINCIPALS_URL, 'title.principals.tsv.gz', verbose=verbose), 'rt') as f:
        total = 0
        for _ in f:
            total += 1
    print(f'Done counting. Will insert {total} principals.')
    
    skip_count = (await db.query('SELECT count() FROM worked GROUP ALL'))[0]['count']

    with gzip.open(download_or_open(TITLE_PRINCIPALS_URL, 'title.principals.tsv.gz'), 'rt') as f:
        header = next(f)  # skip header
        if verbose:
            print('Loading principals ("worked" relations) into database...')
        
        count = 0
        records = []
        for line in f:
            tconst, ordering, nconst, category, job, characters = line.strip().split('\t')
            
            # Replace "\\N" with None for SurrealDB
            if category == "\\N":
                category = None
            if job == "\\N":
                job = None
            if characters == "\\N":
                characters = None

            count += 1
            
            if count > skip_count:
                record = {
                    "out": RecordID('title', tconst),
                    "in": RecordID('name', nconst),
                    "ordering": int(ordering),
                    "category": category,
                    "job": job,
                    "characters": characters
                }
                records.append(record)
            
            if len(records) >= batch_size:
                await db.insert_relation('worked', records) 
                records = []
                if verbose and count % 10000 == 0:
                    percent = 100.0 * count / total
                    print(f"\rLoaded {count} principals ({percent:.1f}%)...", end='', flush=True)
                
        # Insert any remaining records
        if records:
            await db.insert_relation('worked', records) 
        
        if verbose:
            print(f'\rLoaded {count} principals ("worked" relations). Done')


async def load_ratings(db, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    print('Counting ratings to update...')
    with gzip.open(download_or_open(TITLE_RATINGS_URL, 'title.ratings.tsv.gz', verbose=verbose), 'rt') as f:
        total = 0
        for _ in f:
            total += 1
    print(f'Done counting. Will update {total} ratings.')

    with gzip.open(download_or_open(TITLE_RATINGS_URL, 'title.ratings.tsv.gz'), 'rt') as f:
        header = next(f)  # skip header
        if verbose:
            print('Loading ratings into database...')
        
        count = 0
        batch_updates = []
        
        for line in f:
            tconst, averageRating, numVotes = line.strip().split('\t')
            
            # Prepare update data
            update_data = {
                "id": f"title:{tconst}",
                "averageRating": float(averageRating),
                "numVotes": int(numVotes)
            }
            batch_updates.append(update_data)
            
            if len(batch_updates) >= batch_size:
                await db.update("title", batch_updates)
                count += len(batch_updates)
                batch_updates = []
                if verbose and count % 10000 == 0:
                    percent = 100.0 * count / total
                    print(f"\rUpdated {count} ratings ({percent:.1f}%)...", end='', flush=True)
        
        # Update any remaining records
        if batch_updates:
            await db.update("title", batch_updates)
            count += len(batch_updates)
        
        if verbose:
            print(f"\rUpdated {count} ratings. Done")


async def main():
    try:
        # Connect to SurrealDB
        db = AsyncSurreal(f"ws://{SURREALDB_HOST}:{SURREALDB_PORT}/rpc")
        
        # Sign in to SurrealDB
        await db.signin({"username": SURREALDB_USER, "password": SURREALDB_PASS})
        
        # Use the specified namespace and database
        await db.use(SURREALDB_NS, SURREALDB_DB)
        
        # Create schema
        await create_schema(db)
        
        # Load data
        await load_names(db, verbose=True)
        await load_titles(db, verbose=True)
        await load_principals(db, verbose=True)
        await load_ratings(db, verbose=True)
        
    finally:
        # Close the connection
        await db.close()


if __name__ == '__main__':
    asyncio.run(main())
