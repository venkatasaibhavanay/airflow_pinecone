
import json
from sentence_transformers import SentenceTransformer
from pinecone import Pinecone, ServerlessSpec

PINECONE_API_KEY = "pcsk_6wxSZs_UR9ELBP9N837Sxemrqi4dUfJXb5gvoBvKTxrg8pWdfrP7MCaSigJ7HsAsPihFGR"

pc = Pinecone(api_key=PINECONE_API_KEY)

index_name = "homework10-index"

if index_name not in pc.list_indexes().names():
    pc.create_index(
        name=index_name,
        dimension=384,
        metric="cosine",
        spec=ServerlessSpec(
            cloud="aws",
            region="us-east-1"
        )
    )

index = pc.Index(index_name)

model = SentenceTransformer("all-MiniLM-L6-v2")

with open("dags/input.json", "r") as f:
    data = json.load(f)

vectors = []
for item in data:
    embedding = model.encode(item["text"]).tolist()
    vectors.append({
        "id": item["id"],
        "values": embedding
    })

index.upsert(vectors)

print("Uploaded successfully!")

index.upsert(vectors)

print("Uploaded successfully!")

# 🔍 Search test
query = "What is Airflow?"
query_embedding = model.encode(query).tolist()

results = index.query(vector=query_embedding, top_k=2)

print("Search Results:", results)