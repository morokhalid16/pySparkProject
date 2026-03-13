from pathlib import Path
import sys

from pyspark import SparkConf, SparkContext

CURRENT_DIR = Path(__file__).resolve().parent

if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

from stackoverflow import StackOverflow


def main() -> None:
    conf = SparkConf().setMaster("local[2]").setAppName("StackOverflow")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    # Send the local module to Spark workers
    sc.addPyFile(str(CURRENT_DIR / "stackoverflow.py"))

    so = StackOverflow()

    # Path to: pyspark-learning-lab/data/stackoverflow.csv
    input_file = CURRENT_DIR.parent.parent.parent / "data" / "stackoverflow.csv"

    print(f"Using dataset: {input_file}")

    lines = sc.textFile(str(input_file))

    raw = so.raw_postings(lines)
    print("raw_postings OK")

    grouped = so.grouped_postings(raw)
    print("grouped_postings OK")

    scored = so.scored_postings(grouped)
    print("scored_postings OK")

    vectors = so.vector_postings(scored)
    print("vector_postings OK")

    initial_means = so.sample_vectors(vectors)
    print("sample_vectors OK")

    final_means = so.kmeans(initial_means, vectors, debug=True)
    print("kmeans OK")

    results = so.cluster_results(final_means, vectors)
    print("cluster_results OK")

    so.print_results(results)

    sc.stop()


if __name__ == "__main__":
    main()