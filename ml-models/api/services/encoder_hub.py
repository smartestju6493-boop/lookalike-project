from __future__ import annotations

"""검색용 임베딩 모델 로더"""

import threading
from typing import Any, List

import numpy as np
from PIL import Image


class EncoderHub:
    """CLIP/SBERT 모델을 로드하고 임베딩 함수를 제공한다."""

    def __init__(self) -> None:
        self._clip_model: Any = None
        self._sbert_model: Any = None
        # 스레드풀에서 동시 호출되므로 모델별로 추론을 직렬화한다.
        # (모델이 다르면 CLIP·SBERT는 동시에 실행 가능)
        self._clip_lock = threading.Lock()
        self._sbert_lock = threading.Lock()

    def load(self) -> None:
        # 모듈 import 시점 실패를 피하기 위해
        # 모델 의존성은 startup 시점에 지연 import한다.
        from fashion_clip.fashion_clip import FashionCLIP
        from sentence_transformers import SentenceTransformer

        self._clip_model = FashionCLIP(model_name="fashion-clip")
        self._sbert_model = SentenceTransformer("jhgan/ko-sroberta-sts")

    def encode_image_clip(self, image: Image.Image) -> List[float]:
        with self._clip_lock:
            emb = self._clip_model.encode_images([image], batch_size=1)
        return np.asarray(emb[0], dtype=np.float32).tolist()

    def encode_text_sbert(self, text: str) -> List[float]:
        with self._sbert_lock:
            vec = self._sbert_model.encode(text, normalize_embeddings=False)
        return np.asarray(vec, dtype=np.float32).tolist()
