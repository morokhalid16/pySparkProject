from dataclasses import dataclass
from pathlib import Path
import time
from pyspark import SparkConf, SparkContext


# -----------------------------
# 1) Modèle + parsing (tout dans le même fichier)
# -----------------------------
@dataclass
class WikipediaArticle:
    title: str
    text: str

    # Même logique que le TP Scala (simple, pas robuste à "Scala," etc.)
    def mentions_language(self, lang):
        """
        Hint:
        - Découpe le texte avec split(" ")
        - Vérifie si `lang` est présent dans la liste
        - Garde exactement la logique simple du TP Scala
        """
        pass


def load_lines():
    """
    Charge le dataset.
    Adapte le chemin si besoin.
    """
    # Option A : dataset dans le même dossier que ce script
    # path = Path(__file__).resolve().parent / "wikipedia-grading.dat"

    # Option B : dataset dans un sous-dossier wikipedia/
    path = Path('data/wikipedia-grading.dat')

    if not path.exists():
        raise FileNotFoundError(f"Dataset introuvable: {path}")

    return path.read_text(encoding="utf-8").splitlines()


def parse_line(line):
    """
    Hint:
    - Le format est: <title>...</title><text>...</text>
    - Trouver la position de '</title><text>'
    - Extraire title et text avec slicing
    - Retourner un WikipediaArticle(title, text)
    """
    pass


# -----------------------------
# 2) Fonctions du TP (à compléter)
# -----------------------------
def occurrences_of_lang(lang, rdd):
    """
    Nb d'articles contenant au moins une fois lang.

    Hint:
    - Utilise rdd.filter(...)
    - Appelle a.mentions_language(lang)
    - Termine par .count()
    """
    pass


def rank_langs(langs, rdd):
    """
    Part 1 : naïf

    Hint:
    - Pour chaque langage, calcule occurrences_of_lang(lang, rdd)
    - Construit une liste de tuples (lang, count)
    - Trie par count décroissant avec sorted(..., reverse=True)
    """
    pass


def make_index(langs, rdd):
    """
    Part 2 : index inversé (lang -> articles)

    Hint:
    - Un article peut mentionner plusieurs langages => flatMap
    - Génère des couples (lang, article) seulement si l'article mentionne lang
    - Puis groupByKey()
    """
    pass


def rank_langs_using_index(index_rdd):
    """
    Part 2 : classement à partir de l'index

    Hint:
    - index_rdd contient (lang, iterable_d_articles)
    - Compter combien d'articles par langage (mapValues)
    - Trier par nombre décroissant
    - collect() à la fin
    """
    pass


def rank_langs_reduce_by_key(langs, rdd):
    """
    Part 3 : version plus efficace (lang -> 1 puis reduceByKey)

    Hint:
    - flatMap pour produire (lang, 1) pour chaque langage trouvé dans un article
    - reduceByKey pour sommer
    - sortBy décroissant
    - collect() à la fin
    """
    pass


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
        # Hint:
        # - Charger les lignes avec load_lines()
        # - parallelize(...)
        # - map(parse_line)
        # - cache() pour éviter de recalculer à chaque action
        wiki_rdd = None
        pass

        # Part 1
        ranked1 = timed("Part 1 (naive ranking)", lambda: rank_langs(langs, wiki_rdd))
        print("Part 1:", ranked1)

        # Part 2
        # Hint:
        # - Construire l'index avec make_index(...)
        # - cache() si tu veux comparer les timings proprement
        index = None
        pass

        ranked2 = timed("Part 2 (using inverted index)", lambda: rank_langs_using_index(index))
        print("Part 2:", ranked2)

        # Part 3
        ranked3 = timed("Part 3 (reduceByKey)", lambda: rank_langs_reduce_by_key(langs, wiki_rdd))
        print("Part 3:", ranked3)

    finally:
        sc.stop()