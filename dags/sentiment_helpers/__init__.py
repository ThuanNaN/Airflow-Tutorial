"""Plain-Python helpers for the capstone sentiment pipeline (no scheduler imports here)."""
import numpy as np
import pandas as pd

POSITIVE = ["tuyệt", "vời", "hay", "tốt", "thích", "đẹp", "mượt", "nhanh", "xuất", "sắc"]
NEGATIVE = ["tệ", "dở", "chán", "kém", "chậm", "hỏng", "lỗi", "thất", "vọng", "phí"]
NEUTRAL = ["sản", "phẩm", "dịch", "vụ", "giao", "hàng", "hôm", "nay", "tôi", "mua", "cửa", "shop", "đóng", "gói", "giá", "màu", "máy", "ứng", "dụng", "bạn"]
SEED = 42


def make_dataset(n=1000, seed=SEED):
    """Synthetic Vietnamese reviews. Texts are unique; ~3% of labels are flipped so accuracy < 1.0."""
    rng = np.random.RandomState(seed)
    rows, seen = [], set()
    while len(rows) < n:
        label = int(rng.randint(2))
        own, other = (POSITIVE, NEGATIVE) if label == 1 else (NEGATIVE, POSITIVE)
        words = []
        for _ in range(int(rng.randint(8, 13))):
            r = rng.rand()
            pool = own if r < 0.40 else other if r < 0.46 else NEUTRAL
            words.append(pool[int(rng.randint(len(pool)))])
        text = " ".join(words)
        if text in seen:
            continue
        seen.add(text)
        if rng.rand() < 0.03:
            label = 1 - label
        rows.append((text, label))
    return pd.DataFrame(rows, columns=["text", "label"])


def split(df, seed=SEED):
    from sklearn.model_selection import train_test_split

    train, test = train_test_split(df, test_size=0.2, random_state=seed, stratify=df["label"])
    return train.reset_index(drop=True), test.reset_index(drop=True)


def make_vectorizer():
    from sklearn.feature_extraction.text import TfidfVectorizer

    # default token_pattern is Unicode-aware: Vietnamese diacritics are kept
    return TfidfVectorizer(lowercase=True)


def fit_pipeline(train, c=1.0):
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline

    pipe = Pipeline([("tfidf", make_vectorizer()), ("clf", LogisticRegression(C=c, max_iter=1000, random_state=SEED))])
    return pipe.fit(train["text"], train["label"])


def accuracy(model, df):
    from sklearn.metrics import accuracy_score

    return float(accuracy_score(df["label"], model.predict(df["text"])))
