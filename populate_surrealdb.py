#!/usr/bin/env python3
import requests
import gzip
import os
import argparse
from surrealdb import Surreal, RecordID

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

def create_schema(db):
    # Define schemas and relationships
    db.query("""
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

def create_indices(db):
    # Define indices
    db.query("""
    DEFINE ANALYZER search_analyzer TOKENIZERS class FILTERS lowercase, ascii, edgengram(2, 5); 
    DEFINE INDEX name_index ON TABLE name FIELDS primaryName SEARCH ANALYZER search_analyzer;
    DEFINE INDEX title_index ON TABLE title FIELDS primaryTitle SEARCH ANALYZER search_analyzer;
    
    DEFINE INDEX title_votes_idx ON title FIELDS numVotes;
    """)

def get_top_titles_by_ratings(db, top_n, verbose=False):
    """Get the top N titles by number of ratings"""
    if verbose:
        print(f'Getting top {top_n} titles by number of ratings...')
    
    top_titles = {}
    
    with gzip.open(download_or_open(TITLE_RATINGS_URL, 'title.ratings.tsv.gz', verbose=verbose), 'rt') as f:
        next(f)  # skip header
        
        # Read all ratings into memory and sort
        ratings = []
        for line in f:
            tconst, averageRating, numVotes = line.strip().split('\t')
            ratings.append((tconst, float(averageRating), int(numVotes)))
        
        # Sort by numVotes in descending order
        ratings.sort(key=lambda x: x[2], reverse=True)
        
        # Take top N
        top_ratings = ratings[:top_n]
        
        if verbose:
            print(f'Selected top {len(top_ratings)} titles with ratings')
        
        # Store top titles in a dictionary for quick lookup
        for tconst, averageRating, numVotes in top_ratings:
            top_titles[tconst] = {
                "averageRating": averageRating,
                "numVotes": numVotes
            }
    
    return top_titles

def load_titles(db, top_titles, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    """Load only the top titles into database"""
    if verbose:
        print(f'Loading {len(top_titles)} top titles into database...')
    
    with gzip.open(download_or_open(TITLE_BASICS_URL, 'title.basics.tsv.gz'), 'rt') as f:
        next(f)  # skip header
        
        count = 0
        inserted = 0
        records = []
        
        for line in f:
            tconst, titleType, primaryTitle, originalTitle, isAdult, startYear, endYear, runtimeMinutes, genres = line.strip().split('\t')
            
            count += 1
            
            # Only process titles that are in our top titles list
            if tconst in top_titles:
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
                    "numVotes": top_titles[tconst]["numVotes"],
                    "averageRating": top_titles[tconst]["averageRating"]
                }
                records.append(record)
                inserted += 1
                
                if len(records) >= batch_size:
                    db.insert('title', records)
                    records = []
                    if verbose:
                        print(f"\rProcessed {count} titles, inserted {inserted}...", end='', flush=True)
            
            if verbose and count % 10000 == 0:
                print(f"\rProcessed {count} titles, inserted {inserted}...", end='', flush=True)
        
        # Insert any remaining records
        if records:
            db.insert('title', records)
        
        if verbose:
            print(f"\rProcessed {count} titles, inserted {inserted}. Done")

def get_relevant_names(db, top_titles, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    """
    Scan through principals, add worked relations for top titles,
    and collect nconst values for names that need to be inserted
    """
    if verbose:
        print('Processing principals and collecting relevant names...')
    
    relevant_names = set()
    
    with gzip.open(download_or_open(TITLE_PRINCIPALS_URL, 'title.principals.tsv.gz'), 'rt') as f:
        next(f)  # skip header
        
        count = 0
        inserted = 0
        records = []
        
        for line in f:
            tconst, ordering, nconst, category, job, characters = line.strip().split('\t')
            
            count += 1
            
            # Only process principals for top titles
            if tconst in top_titles:
                # Add this name to our set of relevant names
                relevant_names.add(nconst)
                
                # Replace "\\N" with None for SurrealDB
                if category == "\\N":
                    category = None
                if job == "\\N":
                    job = None
                if characters == "\\N":
                    characters = None
                
                record = {
                    "out": RecordID('title', tconst),
                    "in": RecordID('name', nconst),
                    "ordering": int(ordering),
                    "category": category,
                    "job": job,
                    "characters": characters
                }
                records.append(record)
                inserted += 1
                
                if len(records) >= batch_size:
                    db.insert_relation('worked', records) 
                    records = []
            
            if verbose and count % 10000 == 0:
                print(f"\rProcessed {count} principals, inserted {inserted} relations, found {len(relevant_names)} names...", end='', flush=True)
        
        # Insert any remaining records
        if records:
            db.insert_relation('worked', records)
        
        if verbose:
            print(f"\rProcessed {count} principals, inserted {inserted} relations, found {len(relevant_names)} names. Done")
    
    return relevant_names

def load_relevant_names(db, relevant_names, batch_size=DEFAULT_BATCH_SIZE, verbose=False):
    """Load only the names that are relevant to our top titles"""
    if verbose:
        print(f'Loading {len(relevant_names)} relevant names into database...')
    
    with gzip.open(download_or_open(NAME_BASICS_URL, 'name.basics.tsv.gz'), 'rt') as f:
        next(f)  # skip header
        
        count = 0
        inserted = 0
        records = []
        
        for line in f:
            nconst, primaryName, birthYear, deathYear, primaryProfession, knownForTitles = line.strip().split('\t')
            
            count += 1
            
            # Only process names that are in our relevant names set
            if nconst in relevant_names:
                # Replace "\\N" with None for SurrealDB
                if birthYear == "\\N":
                    birthYear = None
                if deathYear == "\\N":
                    deathYear = None
                if primaryProfession == "\\N":
                    primaryProfession = None
                if knownForTitles == "\\N":
                    knownForTitles = None
                
                record = {
                    "id": RecordID('name', nconst),
                    "primaryName": primaryName,
                    "birthYear": birthYear,
                    "deathYear": deathYear,
                    "primaryProfession": primaryProfession,
                    "knownForTitles": knownForTitles
                }
                records.append(record)
                inserted += 1
                
                if len(records) >= batch_size:
                    db.insert('name', records)
                    records = []
            
            if verbose and count % 10000 == 0:
                print(f"\rProcessed {count} names, inserted {inserted}...", end='', flush=True)
        
        # Insert any remaining records
        if records:
            db.insert('name', records)
        
        if verbose:
            print(f"\rProcessed {count} names, inserted {inserted}. Done")

def main():
    # Set up CLI argument parsing
    parser = argparse.ArgumentParser(description='Load IMDB data into SurrealDB')
    parser.add_argument('-n', '--top', type=int, default=1000,
                        help='Number of top titles by ratings to include (default: 1000)')
    parser.add_argument('-b', '--batch-size', type=int, default=DEFAULT_BATCH_SIZE,
                        help=f'Batch size for database operations (default: {DEFAULT_BATCH_SIZE})')
    parser.add_argument('-v', '--verbose', action='store_true',
                        help='Enable verbose output')
    
    args = parser.parse_args()
    
    try:
        # Connect to SurrealDB
        db = Surreal(f"ws://{SURREALDB_HOST}:{SURREALDB_PORT}/rpc")
        
        # Sign in to SurrealDB
        db.signin({"username": SURREALDB_USER, "password": SURREALDB_PASS})
        
        # Use the specified namespace and database
        db.use(SURREALDB_NS, SURREALDB_DB)
        
        # Create schema
        create_schema(db)
        create_indices(db)
        
        # Get top N titles by number of ratings
        top_titles = get_top_titles_by_ratings(db, args.top, verbose=args.verbose)
        
        # Load only the top titles
        load_titles(db, top_titles, batch_size=args.batch_size, verbose=args.verbose)
        
        # Process principals and get relevant names
        relevant_names = get_relevant_names(db, top_titles, batch_size=args.batch_size, verbose=args.verbose)
        
        # Load only the relevant names
        load_relevant_names(db, relevant_names, batch_size=args.batch_size, verbose=args.verbose)
        
        print(f'Successfully loaded data for top {args.top} titles with all related names and relationships')
        
    finally:
        # Close the connection
        db.close()

if __name__ == '__main__':
    main()
