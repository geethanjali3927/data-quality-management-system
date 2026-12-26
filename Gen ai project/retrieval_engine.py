from dataclasses import dataclass

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity


@dataclass
class ReferenceChunk:
    text: str
    document_id: str
    filename: str
    location_type: str
    location_number: int


class RetrievalEngine:
    def __init__(self, chunks: list[ReferenceChunk]):
        self.chunks = [
            chunk for chunk in chunks
            if isinstance(chunk.text, str) and chunk.text.strip()
        ]
        self.vectorizer = None
        self.matrix = None
        if self.chunks:
            self.vectorizer = TfidfVectorizer(
                lowercase=True,
                ngram_range=(1, 2),
                token_pattern=r"(?u)\b\w+\b",
            )
            self.matrix = self.vectorizer.fit_transform([chunk.text for chunk in self.chunks])

    def retrieve(self, query: str, threshold: float = 0.15, top_k: int = 5) -> list[tuple[ReferenceChunk, float]]:
        if not query or self.matrix is None:
            return []
        query_vector = self.vectorizer.transform([query])
        scores = cosine_similarity(query_vector, self.matrix)[0]
        ranked = sorted(
            ((self.chunks[index], float(scores[index])) for index in range(len(self.chunks))),
            key=lambda item: item[1],
            reverse=True,
        )
        return [(chunk, score) for chunk, score in ranked[:top_k] if score >= threshold]
