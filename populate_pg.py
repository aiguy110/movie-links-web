#!/usr/bin/env python3
import requests
import gzip
import os
import psycopg2
from psycopg2.extras import execute_values

# URLs for data download
NAME_BASICS_URL = 'https://datasets.imdbws.com/name.basics.tsv.gz'
TITLE_BASICS_URL = 'https://datasets.imdbws.com/title.basics.tsv.gz'
TITLE_PRINCIPALS_URL = 'https://datasets.imdbws.com/title.principals.tsv.gz'
TITLE_RATINGS_URL = 'https://datasets.imdbws.com/title.ratings.tsv.gz'

# Database connection details from environment variables
DB_NAME = os.getenv('DB_NAME', 'imdb')
DB_USER = os.getenv('DB_USER', 'postgres')
DB_PASS = os.getenv('DB_PASS', 'password')
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_PORT = os.getenv('DB_PORT', '5432')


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


def init_schema(cursor):
    # Schema initialization commands adjusted for PostgreSQL
    cursor.execute('DROP TABLE IF EXISTS names CASCADE')
    cursor.execute('''CREATE TABLE names (
        nconst TEXT PRIMARY KEY,
        primaryName TEXT,
        birthYear TEXT,
        deathYear TEXT,
        primaryProfession TEXT,
        knownForTitles TEXT
    )''')

    cursor.execute('DROP TABLE IF EXISTS titles CASCADE')
    cursor.execute('''CREATE TABLE titles (
        tconst TEXT PRIMARY KEY,
        titleType TEXT,
        primaryTitle TEXT,
        originalTitle TEXT,
        isAdult INTEGER,
        startYear TEXT,
        endYear TEXT,
        runtimeMinutes TEXT,
        genres TEXT,
        numVotes INTEGER,
        averageRating REAL
    )''')

    cursor.execute('DROP TABLE IF EXISTS principals CASCADE')
    cursor.execute('''CREATE TABLE principals (
        tconst TEXT,
        ordering INTEGER,
        nconst TEXT,
        category TEXT,
        job TEXT,
        characters TEXT,
        FOREIGN KEY(tconst) REFERENCES titles(tconst) ON DELETE CASCADE,
        FOREIGN KEY(nconst) REFERENCES names(nconst) ON DELETE CASCADE
    )''')


def create_indices(cursor, verbose=False):
    if verbose:
        print('Creating indices...', end='', flush=True)
    cursor.execute('CREATE INDEX IF NOT EXISTS titles_numvotes_idx ON titles(numvotes)')
    cursor.execute('CREATE INDEX IF NOT EXISTS principals_tconst_idx ON principals(tconst)')
    cursor.execute('CREATE INDEX IF NOT EXISTS principals_nconst_idx ON principals(nconst)')
    if verbose:
        print('Done')


def load_names(cursor, batch_size=1000, verbose=False):
    with gzip.open(download_or_open(NAME_BASICS_URL, 'name.basics.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading names into database...', end='', flush=True)
        data = []
        for line in f:
            nconst, primaryName, birthYear, deathYear, primaryProfession, knownForTitles = line.strip().split('\t')
            data.append((nconst, primaryName, birthYear, deathYear, primaryProfession, knownForTitles))
            if len(data) >= batch_size:
                execute_values(cursor, "INSERT INTO names VALUES %s", data)
                data = []
        if data:  # insert any remaining data
            execute_values(cursor, "INSERT INTO names VALUES %s", data)
        if verbose:
            print('Done')


def load_titles(cursor, batch_size=1000, verbose=False):
    with gzip.open(download_or_open(TITLE_BASICS_URL, 'title.basics.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading titles into database...', end='', flush=True)
        data = []
        for line in f:
            tconst, titleType, primaryTitle, originalTitle, isAdult, startYear, endYear, runtimeMinutes, genres = line.strip().split('\t')
            data.append((tconst, titleType, primaryTitle, originalTitle, int(isAdult), startYear, endYear, runtimeMinutes, genres))
            if len(data) >= batch_size:
                execute_values(cursor, "INSERT INTO titles VALUES %s", data)
                data = []
        if data:  # insert any remaining data
            execute_values(cursor, "INSERT INTO titles VALUES %s", data)
        if verbose:
            print('Done')


def load_principals(cursor, batch_size=1000, verbose=False):
    with gzip.open(download_or_open(TITLE_PRINCIPALS_URL, 'title.principals.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading principals into database...', end='', flush=True)
        data = []
        for line in f:
            tconst, ordering, nconst, category, job, characters = line.strip().split('\t')
            # Only append data if foreign key exists
            cursor.execute("SELECT 1 FROM names WHERE nconst = %s", (nconst,))
            if cursor.fetchone():
                data.append((tconst, int(ordering), nconst, category, job, characters))
            if len(data) >= batch_size:
                execute_values(cursor, "INSERT INTO principals (tconst, ordering, nconst, category, job, characters) VALUES %s", data)
                data = []
        if data:  # insert any remaining data
            execute_values(cursor, "INSERT INTO principals (tconst, ordering, nconst, category, job, characters) VALUES %s", data)
        if verbose:
            print('Done')


def load_ratings(cursor, batch_size=1000, verbose=False):
    with gzip.open(download_or_open(TITLE_RATINGS_URL, 'title.ratings.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        if verbose:
            print('Loading ratings into database...', end='', flush=True)
        data = []
        for line in f:
            tconst, averageRating, numVotes = line.strip().split('\t')
            data.append((float(averageRating), int(numVotes), tconst))
            if len(data) >= batch_size:
                execute_values(cursor, "UPDATE titles SET averageRating = data.averageRating, numVotes = data.numVotes FROM (VALUES %s) AS data(averageRating, numVotes, tconst) WHERE titles.tconst = data.tconst", data)
                data = []
        if data:  # update any remaining data
            execute_values(cursor, "UPDATE titles SET averageRating = data.averageRating, numVotes = data.numVotes FROM (VALUES %s) AS data(averageRating, numVotes, tconst) WHERE titles.tconst = data.tconst", data)
        if verbose:
            print('Done')


if __name__ == '__main__':
    conn_str = f"dbname='{DB_NAME}' user='{DB_USER}' password='{DB_PASS}' host='{DB_HOST}' port='{DB_PORT}'"
    conn = psycopg2.connect(conn_str)
    cursor = conn.cursor()

    init_schema(cursor)
    load_names(cursor, verbose=True)
    load_titles(cursor, verbose=True)
    load_principals(cursor, verbose=True)
    load_ratings(cursor, verbose=True)
    create_indices(cursor, verbose=True)

    conn.commit()
    conn.close()
