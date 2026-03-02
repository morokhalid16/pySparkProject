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
        """
        Goal:
        Return True if the article text mentions `lang`, otherwise False.

        How to implement:
        1) Split the text into words using split(" ").
        2) Check whether `lang` is in that list.
        3) Return the boolean result.

        Hint:
        - Use Python membership: `x in some_list`
        - Keep the same simple logic as the Scala version
          (do not use regex here).
        """
        pass


def load_lines():
    """
    Load the dataset file and return all lines as a list of strings.

    Notes:
    - Adjust the path if your dataset is stored somewhere else.
    - This function is already implemented for you.
    """
    # Option A: dataset in the same folder as this script
    # path = Path(__file__).resolve().parent / "wikipedia-grading.dat"

    # Option B: dataset in a data/ subfolder
    path = Path("data/wikipedia-grading.dat")

    if not path.exists():
        raise FileNotFoundError(f"Dataset not found: {path}")

    return path.read_text(encoding="utf-8").splitlines()


def parse_line(line):
    """
    Goal:
    Parse one raw line into a WikipediaArticle(title, text).

    Expected input format:
    <title>...</title><text>...</text>

    How to implement:
    1) Define the separator string: "</title><text>"
    2) Find its position in the line (use .find(...))
    3) Extract the title using slicing
    4) Extract the text using slicing
    5) Return WikipediaArticle(title, text)

    Hints:
    - In the original dataset format, the title starts at index 14
      (right after "<title>").
    - The text ends before "</text>" (you can slice using a negative index).
    """
    pass


# -----------------------------
# 2) Assignment functions (to complete)
# -----------------------------
def occurrences_of_lang(lang, rdd):
    """
    Goal:
    Return the number of articles that mention `lang` at least once.

    How to implement:
    1) Filter the RDD to keep only articles that mention `lang`
    2) Count the remaining rows

    Hints:
    - Use rdd.filter(...)
    - Inside the lambda, call article.mentions_language(lang)
    - Finish with .count()
    """
    pass


def rank_langs(langs, rdd):
    """
    Part 1: naive ranking

    Goal:
    Return a list of tuples (language, count), sorted by count descending.

    How to implement:
    1) For each language in `langs`, compute occurrences_of_lang(lang, rdd)
    2) Build a list of tuples: (lang, count)
    3) Sort the list by count in descending order
    4) Return the sorted list

    Hints:
    - A list comprehension is perfect here
    - Use sorted(..., key=lambda x: x[1], reverse=True)
    """
    pass


def make_index(langs, rdd):
    """
    Part 2: inverted index (lang -> articles)

    Goal:
    Build an RDD mapping each language to the articles that mention it.

    Expected output shape:
    RDD[(lang, iterable_of_articles)]

    How to implement:
    1) For each article, generate pairs (lang, article) for all matching languages
    2) Use flatMap because one article can produce multiple pairs
    3) Group by language using groupByKey()

    Hints:
    - In flatMap, return a list of pairs
    - Example pair format: ("Scala", article)
    """
    pass


def rank_langs_using_index(index_rdd):
    """
    Part 2: ranking from the inverted index

    Goal:
    Convert the inverted index into a sorted ranking (lang, count).

    How to implement:
    1) Count how many articles are in each language bucket
       (the value is an iterable of articles)
    2) Sort by count descending
    3) Collect the result to a Python list

    Hints:
    - Use mapValues(...) to transform only the values
    - To count an iterable, you can use sum(1 for _ in iterable)
    - Finish with .collect()
    """
    pass


def rank_langs_reduce_by_key(langs, rdd):
    """
    Part 3: more efficient ranking (lang -> 1, then reduceByKey)

    Goal:
    Compute the ranking directly without building the full grouped index.

    How to implement:
    1) For each article, emit (lang, 1) for each language it mentions
    2) Use reduceByKey to sum the counts per language
    3) Sort by count descending
    4) Collect to a Python list

    Hints:
    - Use flatMap to emit multiple pairs per article
    - reduceByKey(lambda x, y: x + y)
    - sortBy(lambda x: x[1], ascending=False)
    """
    pass


# -----------------------------
# 3) Timing helper
# -----------------------------
def timed(label, fn):
    """
    Run a function, print execution time in milliseconds, and return the result.
    """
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
        # Goal:
        # Create the main RDD of parsed WikipediaArticle objects.
        #
        # How to implement:
        # 1) Load raw lines with load_lines()
        # 2) Parallelize the list with sc.parallelize(...)
        # 3) Parse each line with .map(parse_line)
        # 4) Cache the RDD to avoid recomputing it for each action
        #
        # Hint:
        # - The final result should be an RDD of WikipediaArticle
        wiki_rdd = None
        pass

        # Part 1
        ranked1 = timed("Part 1 (naive ranking)", lambda: rank_langs(langs, wiki_rdd))
        print("Part 1:", ranked1)

        # Part 2
        # Goal:
        # Build and optionally cache the inverted index before timing ranking from it.
        #
        # How to implement:
        # 1) Call make_index(langs, wiki_rdd)
        # 2) (Optional but recommended) cache() the index RDD
        index = None
        pass

        ranked2 = timed("Part 2 (using inverted index)", lambda: rank_langs_using_index(index))
        print("Part 2:", ranked2)

        # Part 3
        ranked3 = timed("Part 3 (reduceByKey)", lambda: rank_langs_reduce_by_key(langs, wiki_rdd))
        print("Part 3:", ranked3)

    finally:
        sc.stop()