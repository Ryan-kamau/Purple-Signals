from database.session import SessionLocal
from services.news_ingestion_service import NewsIngestionService
db = SessionLocal()
try:
    r = NewsIngestionService(db).ingest_feed(
        feed_url="https://thekenyatimes.com/feed/",
        source_label="Kenya Times",
    )
    print(r)
finally:
    db.close()