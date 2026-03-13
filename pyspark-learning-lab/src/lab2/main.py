from pyspark import SparkConf, SparkContext
from stackoverflow import StackOverflow


def main() -> None:
    conf = SparkConf().setMaster("local[2]").setAppName("StackOverflow")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    so = StackOverflow()
    input_file = "pyspark-learning-lab/data/stackoverflow.csv"

    lines = sc.textFile(input_file)

    raw = so.raw_postings(lines)
    print("raw_postings OK")

    grouped = so.grouped_postings(raw)
    if grouped is None:
        raise NotImplementedError("grouped_postings() is not implemented yet.")
    print("grouped_postings OK")

    scored = so.scored_postings(grouped)
    if scored is None:
        raise NotImplementedError("scored_postings() is not implemented yet.")
    print("scored_postings OK")

    vectors = so.vector_postings(scored)
    if vectors is None:
        raise NotImplementedError("vector_postings() is not implemented yet.")
    print("vector_postings OK")

    initial_means = so.sample_vectors(vectors)
    print("sample_vectors OK")

    means = so.kmeans(initial_means, vectors, debug=True)
    if means is None:
        raise NotImplementedError("kmeans() is not implemented yet.")
    print("kmeans OK")

    results = so.cluster_results(means, vectors)
    if results is None:
        raise NotImplementedError("cluster_results() is not implemented yet.")
    print("cluster_results OK")

    so.print_results(results)
    sc.stop()


if __name__ == "__main__":
    main()