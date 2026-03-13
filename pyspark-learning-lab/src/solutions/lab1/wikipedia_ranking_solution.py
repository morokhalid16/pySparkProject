from dataclasses import dataclass
from pathlib import Path
import time
from pyspark import SparkConf, SparkContext


# -----------------------------
# 1) Model + parsing (all in one file)
# -----------------------------
@dataclass
class WikipediaArticle:
    title: str
    text: str

    # Same logic as the Scala assignment (simple, not robust to "Scala,", etc.)
    def mentions_language(self, lang):
        return lang in self.text.split(" ")


def load_lines():
    """
    Load the dataset.
    Adjust the path if needed.
    """
    # Option A: dataset in the same folder as this script
    # path = Path(__file__).resolve().parent / "wikipedia-grading.dat"

    # Option B: dataset in a data/ subfolder
    path = Path("data/wikipedia-grading.dat")

    if not path.exists():
        raise FileNotFoundError(f"Dataset not found: {path}")

    return path.read_text(encoding="utf-8").splitlines()


def parse_line(line):
    # Expected format: <title>...</title><text>...</text>
    sep = "</title><text>"
    i = line.find(sep)
    title = line[14:i]
    text = line[i + len(sep):-16]
    return WikipediaArticle(title, text)


# -----------------------------
# 2) Assignment functions (answers)
# -----------------------------
def occurrences_of_lang(lang, rdd):
    # Number of articles containing `lang` at least once
    return rdd.filter(lambda a: a.mentions_language(lang)).count()


def rank_langs(langs, rdd):
    # Part 1: naive
    return sorted(
        [(lang, occurrences_of_lang(lang, rdd)) for lang in langs],
        key=lambda x: x[1],
        reverse=True
    )


def make_index(langs, rdd):
    # Part 2: inverted index (lang -> articles)
    return rdd.flatMap(
        lambda a: [(lang, a) for lang in langs if a.mentions_language(lang)]
    ).groupByKey()


def rank_langs_using_index(index_rdd):
    # Part 2: ranking from the index
    return (
        index_rdd
        .mapValues(lambda articles: sum(1 for _ in articles))
        .sortBy(lambda x: x[1], ascending=False)
        .collect()
    )


def rank_langs_reduce_by_key(langs, rdd):
    # Part 3: most efficient version here (lang -> 1 then reduceByKey)
    return (
        rdd.flatMap(
            lambda a: [(lang, 1) for lang in langs if a.mentions_language(lang)]
        )
        .reduceByKey(lambda x, y: x + y)
        .sortBy(lambda x: x[1], ascending=False)
        .collect()
    )


# -----------------------------
# 3) Timing helper
# -----------------------------
def timed(label, fn):
    start = time.time()
    result = fn()
    end = time.time()
    print(f"{label} took {int((end - start) * 1000)} ms")
    return result


# -----------------------------
# 4) Main
# -----------------------------
if __name__ == "__main__":
    langs = [
        "JavaScript", "Java", "PHP", "Python", "C#", "C++", "Ruby", "CSS",
        "Objective-C", "Perl", "Scala", "Haskell", "MATLAB", "Clojure", "Groovy"
    ]

    conf = SparkConf().setAppName("WikipediaTPMinimal").setMaster("local[*]")
    sc = SparkContext.getOrCreate(conf)

    try:
        # Load and parse everything in this file (avoids Spark worker import issues)
        wiki_rdd = sc.parallelize(load_lines()).map(parse_line).cache()

        # Part 1
        ranked1 = timed("Part 1 (naive ranking)", lambda: rank_langs(langs, wiki_rdd))
        print("Part 1:", ranked1)

        # Part 2
        index = make_index(langs, wiki_rdd).cache()
        ranked2 = timed("Part 2 (using inverted index)", lambda: rank_langs_using_index(index))
        print("Part 2:", ranked2)

        # Part 3
        ranked3 = timed("Part 3 (reduceByKey)", lambda: rank_langs_reduce_by_key(langs, wiki_rdd))
        print("Part 3:", ranked3)

    finally:
        sc.stop()