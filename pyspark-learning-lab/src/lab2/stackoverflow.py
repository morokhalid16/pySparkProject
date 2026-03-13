from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Iterable, Iterator, List, Tuple
import random

from pyspark import RDD



# -----------------------------
# Type aliases
# -----------------------------
QID = int
HighScore = int
LangIndex = int


# -----------------------------
# Data model
# -----------------------------
@dataclass
class Posting:
    """
    A raw StackOverflow posting.

    posting_type:
        1 = question
        2 = answer
    id:
        unique id of the posting
    accepted_answer:
        accepted answer id if present
    parent_id:
        for an answer, the question id it belongs to
    score:
        score of the post
    tags:
        tag / language if present
    """
    posting_type: int
    id: int
    accepted_answer: Optional[int]
    parent_id: Optional[QID]
    score: int
    tags: Optional[str]


class StackOverflowInterface:
    """
    Interface-style base class, mirroring the Scala trait.
    Do not change method names/signatures if you want a clean assignment structure.
    """

    def cluster_results(
        self,
        means: List[Tuple[int, int]],
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[str, float, int, int]]:
        raise NotImplementedError

    def grouped_postings(
        self,
        postings: RDD[Posting],
    ) -> RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]]:
        raise NotImplementedError

    def kmeans(
        self,
        means: List[Tuple[int, int]],
        vectors: RDD[Tuple[int, int]],
        iter_num: int = 1,
        debug: bool = False,
    ) -> List[Tuple[int, int]]:
        raise NotImplementedError

    def raw_postings(self, lines: RDD[str]) -> RDD[Posting]:
        raise NotImplementedError

    def sample_vectors(
        self,
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[int, int]]:
        raise NotImplementedError

    def scored_postings(
        self,
        grouped: RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]],
    ) -> RDD[Tuple[Posting, HighScore]]:
        raise NotImplementedError

    def vector_postings(
        self,
        scored: RDD[Tuple[Posting, HighScore]],
    ) -> RDD[Tuple[LangIndex, HighScore]]:
        raise NotImplementedError


class StackOverflow(StackOverflowInterface):
    def __init__(self) -> None:
        self.langs: List[str] = [
            "JavaScript", "Java", "PHP", "Python", "C#", "C++", "Ruby", "CSS",
            "Objective-C", "Perl", "Scala", "Haskell", "MATLAB", "Clojure", "Groovy"
        ]

        self._lang_spread = 50000
        assert self._lang_spread > 0, (
            "If lang_spread is zero we can't recover the language from the input data!"
        )

        self.kmeans_kernels = 45
        self.kmeans_eta = 20.0
        self.kmeans_max_iterations = 120

    @property
    def lang_spread(self) -> int:
        return self._lang_spread

    # -------------------------------------------------
    # Parsing utilities
    # -------------------------------------------------

    def raw_postings(self, lines: RDD[str]) -> RDD[Posting]:
        """
        Parse raw CSV lines into Posting objects.

        How to implement:
        1) Split each line with line.split(",")
        2) Convert numeric fields to int
        3) Convert empty fields ("") to None for:
           - accepted_answer
           - parent_id
        4) If the tags column is missing, use None

        Output:
            RDD[Posting]
        """
        def parse_line(line: str) -> Posting:
            arr = line.split(",")

            accepted_answer = int(arr[2]) if arr[2] != "" else None
            parent_id = int(arr[3]) if arr[3] != "" else None
            tags = arr[5] if len(arr) >= 6 else None

            return Posting(
                posting_type=int(arr[0]),
                id=int(arr[1]),
                accepted_answer=accepted_answer,
                parent_id=parent_id,
                score=int(arr[4]),
                tags=tags,
            )

        return lines.map(parse_line)

    def grouped_postings(
        self,
        postings: RDD[Posting],
    ) -> RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]]:
        """
        Group questions together with their answers.

        How to implement:
        1) Filter questions:
              posting_type == 1
        2) Map questions to:
              (question.id, question)
        3) Filter answers:
              posting_type == 2 and parent_id is not None
        4) Map answers to:
              (answer.parent_id, answer)
        5) Join questions and answers on the question id
        6) Group by key so each question id gets all (question, answer) pairs

        Spark methods to use:
        - filter
        - map
        - join
        - groupByKey

        Expected output shape:
            (qid, Iterable[(question, answer)])
        """
        pass

    def scored_postings(
        self,
        grouped: RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]],
    ) -> RDD[Tuple[Posting, HighScore]]:
        """
        Compute the highest answer score for each question.

        How to implement:
        1) For each (qid, pairs), convert pairs to a list if needed
        2) Extract the question from the first pair
        3) Extract all answer scores
        4) Compute the maximum score
        5) Return:
              (question, high_score)

        Example idea:
            pair_list = list(pairs)
            question = pair_list[0][0]
            high_score = max(answer.score for (_, answer) in pair_list)

        Spark methods to use:
        - map
        """
        pass

    def vector_postings(
        self,
        scored: RDD[Tuple[Posting, HighScore]],
    ) -> RDD[Tuple[LangIndex, HighScore]]:
        """
        Convert (question, high_score) into vectors for k-means.

        Each vector should be:
            (language_index * lang_spread, high_score)

        How to implement:
        1) Look at question.tags
        2) Find the index of that language in self.langs
        3) If the language exists, emit one vector
        4) If not, emit nothing

        Why use flatMap?
        Because you may return:
        - [] if there is no valid language
        - [(vector)] if there is one valid language

        Spark methods to use:
        - flatMap
        """
        def first_lang_in_tag(tag: Optional[str], langs: List[str]) -> Optional[int]:
            if tag is None:
                return None
            try:
                return langs.index(tag)
            except ValueError:
                return None

        pass

    def sample_vectors(
        self,
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[int, int]]:
        """
        Sample initial means for k-means.

        This method is provided already.
        """
        assert self.kmeans_kernels % len(self.langs) == 0, (
            "kmeans_kernels should be a multiple of the number of languages studied."
        )
        per_lang = self.kmeans_kernels // len(self.langs)

        def reservoir_sampling(lang: int, iterator: Iterator[int], size: int) -> List[int]:
            res = [0] * size
            rnd = random.Random(lang)

            for i in range(size):
                try:
                    res[i] = next(iterator)
                except StopIteration:
                    raise AssertionError(f"iterator must have at least {size} elements")

            i = size
            while True:
                try:
                    elt = next(iterator)
                except StopIteration:
                    break

                j = abs(rnd.getrandbits(63)) % (i + 1)
                if j < size:
                    res[j] = elt
                i += 1

            return res

        if self.lang_spread < 500:
            return vectors.distinct().takeSample(False, self.kmeans_kernels, 42)

        grouped = vectors.groupByKey()

        sampled = grouped.flatMap(
            lambda kv: [
                (kv[0], score)
                for score in reservoir_sampling(
                    kv[0],
                    iter(set(kv[1])),
                    per_lang
                )
            ]
        ).collect()

        assert len(sampled) == self.kmeans_kernels, len(sampled)
        return sampled

    # -------------------------------------------------
    # K-means
    # -------------------------------------------------

    def kmeans(
        self,
        means: List[Tuple[int, int]],
        vectors: RDD[Tuple[int, int]],
        iter_num: int = 1,
        debug: bool = False,
    ) -> List[Tuple[int, int]]:
        """
        Main k-means computation.

        How to implement:
        1) For each vector, find the closest mean:
              (closest_mean, vector)
        2) Group all vectors by their closest mean
        3) Compute the average vector for each group
        4) Build a dictionary:
              old_mean -> new_mean
        5) Rebuild the new means list in the same order as `means`
        6) Compute the total distance between old means and new means
        7) Stop if converged, otherwise call kmeans again

        Important:
        - Keep the same order as the original `means`
        - If one mean gets no points, keep it unchanged

        Spark methods to use:
        - map
        - groupByKey
        - mapValues or map
        - collectAsMap
        """
        pass

    # -------------------------------------------------
    # K-means utilities
    # -------------------------------------------------

    def converged(self, distance: float) -> bool:
        return distance < self.kmeans_eta

    def euclidean_distance(self, v1: Tuple[int, int], v2: Tuple[int, int]) -> float:
        part1 = float(v1[0] - v2[0]) * (v1[0] - v2[0])
        part2 = float(v1[1] - v2[1]) * (v1[1] - v2[1])
        return part1 + part2

    def euclidean_distance_arrays(
        self,
        a1: List[Tuple[int, int]],
        a2: List[Tuple[int, int]],
    ) -> float:
        assert len(a1) == len(a2)
        total = 0.0
        for i in range(len(a1)):
            total += self.euclidean_distance(a1[i], a2[i])
        return total

    def find_closest(
        self,
        p: Tuple[int, int],
        centers: List[Tuple[int, int]],
    ) -> Tuple[int, int]:
        best_center = None
        closest = float("inf")

        for center in centers:
            dist = self.euclidean_distance(p, center)
            if dist < closest:
                closest = dist
                best_center = center

        assert best_center is not None
        return best_center

    def average_vectors(self, ps: Iterable[Tuple[int, int]]) -> Tuple[int, int]:
        count = 0
        comp1 = 0
        comp2 = 0

        for x, y in ps:
            comp1 += x
            comp2 += y
            count += 1

        return (comp1 // count, comp2 // count)

    # -------------------------------------------------
    # Displaying results
    # -------------------------------------------------

    def cluster_results(
        self,
        means: List[Tuple[int, int]],
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[str, float, int, int]]:
        """
        Compute final summaries for each cluster.

        Output tuple format:
            (dominant_language, percent, cluster_size, median_score)

        How to implement:
        1) Assign each vector to its closest mean
        2) Group vectors by mean
        3) For each cluster:
           - recover language index with:
                 vector[0] // self.lang_spread
           - count how many vectors belong to each language
           - find the most common language
           - compute:
                 dominant language label
                 dominant language percent
                 cluster size
                 median score
        4) Collect all cluster summaries
        5) Sort by median score

        Notes:
        - vector = (lang_index * lang_spread, high_score)
        - score is vector[1]
        - median can be computed by sorting scores and taking the middle element

        Spark methods to use:
        - map
        - groupByKey
        - mapValues or map
        - collect
        """
        pass

    def print_results(self, results: List[Tuple[str, float, int, int]]) -> None:
        print("Resulting clusters:")
        print("  Score  Dominant language (%percent)  Questions")
        print("================================================")
        for lang, percent, size, score in results:
            print(f"{score:7d}  {lang:<17s} ({percent:<5.1f}%)      {size:7d}")