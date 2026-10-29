import os
from config import CHUNK_SIZE, CHUNK_COUNT, FILE_SIZE
import hashlib

chunks: list[tuple[str, bytes]] = []

def create_random_binary_file(size_in_bytes):
    return os.urandom(size_in_bytes)

def chunk_file(file, chunk_number,chunk_size):
    for chunk_number in range(FILE_SIZE // chunk_size):
        bytechunk = file[chunk_number*chunk_size:chunk_number*chunk_size + chunk_size]
        chunk_hash = hashlib.sha256(bytechunk.encode()).hexdigest()
        chunks.append((chunk_hash, bytechunk.encode()))
        print(f"Chunk {chunk_number} created: {chunk_hash} ({len(bytechunk)} bytes)")
        chunk_number += 1
    
def main():
    pass

file = create_random_binary_file(FILE_SIZE)  # Generates a file with the specified file size
chunk_file('random_file.bin', 0, CHUNK_SIZE)  # Chunks the file into specified chunk size