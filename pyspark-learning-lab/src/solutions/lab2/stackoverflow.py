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
        Convert raw CSV lines into Posting objects.
        """

        def parse_line(line: str) -> Posting:
            parts = line.split(",")

            posting_type = int(parts[0])
            post_id = int(parts[1])

            if parts[2] == "":
                accepted_answer = None
            else:
                accepted_answer = int(parts[2])

            if parts[3] == "":
                parent_id = None
            else:
                parent_id = int(parts[3])

            score = int(parts[4])

            if len(parts) >= 6 and parts[5] != "":
                tags = parts[5]
            else:
                tags = None

            return Posting(
                posting_type=posting_type,
                id=post_id,
                accepted_answer=accepted_answer,
                parent_id=parent_id,
                score=score,
                tags=tags,
            )

        return lines.map(parse_line)

    def grouped_postings(
        self,
        postings: RDD[Posting],
    ) -> RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]]:
        """
        Group each question with all its answers.

        Final result:
            (question_id, Iterable[(question, answer)])
        """

        # Step 1: keep only questions
        questions = postings.filter(lambda post: post.posting_type == 1)

        # Step 2: transform each question into:
        #         (question_id, question)
        questions_by_id = questions.map(lambda question: (question.id, question))

        # Step 3: keep only answers that have a parent question id
        answers = postings.filter(
            lambda post: post.posting_type == 2 and post.parent_id is not None
        )

        # Step 4: transform each answer into:
        #         (parent_question_id, answer)
        answers_by_question_id = answers.map(
            lambda answer: (answer.parent_id, answer)
        )

        # Step 5: join questions with answers using the question id
        # Result shape:
        #     (question_id, (question, answer))
        joined = questions_by_id.join(answers_by_question_id)

        # Step 6: group all (question, answer) pairs by question id
        grouped = joined.groupByKey()

        return grouped

    def scored_postings(
        self,
        grouped: RDD[Tuple[QID, Iterable[Tuple[Posting, Posting]]]],
    ) -> RDD[Tuple[Posting, HighScore]]:
        """
        For each question, compute the highest answer score.

        Final result:
            (question, highest_answer_score)
        """

        def compute_high_score(
            item: Tuple[QID, Iterable[Tuple[Posting, Posting]]]
        ) -> Tuple[Posting, HighScore]:
            question_id, question_answer_pairs = item

            # Convert iterable to list so it is easier to inspect/use
            pairs_list = list(question_answer_pairs)

            # Every pair looks like:
            #   (question, answer)
            # The question is repeated, so taking the first one is enough
            first_pair = pairs_list[0]
            question = first_pair[0]

            # Extract all answer scores
            answer_scores = []
            for pair in pairs_list:
                answer = pair[1]
                answer_scores.append(answer.score)

            # Find the maximum score among answers
            highest_score = max(answer_scores)

            return (question, highest_score)

        return grouped.map(compute_high_score)

    def vector_postings(
        self,
        scored: RDD[Tuple[Posting, HighScore]],
    ) -> RDD[Tuple[LangIndex, HighScore]]:
        """
        Convert each (question, high_score) into a vector:
            (language_index * lang_spread, high_score)
        """

        def first_lang_in_tag(tag: Optional[str]) -> Optional[int]:
            """
            Return the index of the language in self.langs.
            If tag is None or not found, return None.
            """
            if tag is None:
                return None

            try:
                return self.langs.index(tag)
            except ValueError:
                return None

        def make_vector(item: Tuple[Posting, HighScore]) -> List[Tuple[LangIndex, HighScore]]:
            question, high_score = item

            language_index = first_lang_in_tag(question.tags)

            # If the question tag is not one of the studied languages,
            # return nothing
            if language_index is None:
                return []

            # Spread the language index so that languages are far apart
            scaled_language_index = language_index * self.lang_spread

            return [(scaled_language_index, high_score)]

        return scored.flatMap(make_vector)

    def sample_vectors(
        self,
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[int, int]]:
        """
        Sample initial means for k-means.
        """
        assert self.kmeans_kernels % len(self.langs) == 0, (
            "kmeans_kernels should be a multiple of the number of languages studied."
        )
        per_lang = self.kmeans_kernels // len(self.langs)

        def reservoir_sampling(lang: int, iterator: Iterator[int], size: int) -> List[int]:
            result = [0] * size
            rnd = random.Random(lang)

            for i in range(size):
                try:
                    result[i] = next(iterator)
                except StopIteration:
                    raise AssertionError(f"iterator must have at least {size} elements")

            i = size
            while True:
                try:
                    element = next(iterator)
                except StopIteration:
                    break

                j = abs(rnd.getrandbits(63)) % (i + 1)
                if j < size:
                    result[j] = element
                i += 1

            return result

        if self.lang_spread < 500:
            return vectors.distinct().takeSample(False, self.kmeans_kernels, 42)

        vectors_grouped_by_language = vectors.groupByKey()

        sampled_vectors = vectors_grouped_by_language.flatMap(
            lambda item: [
                (item[0], score)
                for score in reservoir_sampling(
                    item[0],
                    iter(set(item[1])),
                    per_lang
                )
            ]
        ).collect()

        assert len(sampled_vectors) == self.kmeans_kernels, len(sampled_vectors)
        return sampled_vectors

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
        Run k-means until convergence or max iterations.
        """

        # Step 1: for each vector, find the closest current mean
        # Result:
        #   (closest_mean, vector)
        vectors_with_closest_mean = vectors.map(
            lambda vector: (self.find_closest(vector, means), vector)
        )

        # Step 2: group vectors by their closest mean
        grouped_vectors = vectors_with_closest_mean.groupByKey()

        # Step 3: for each group, compute the new average vector
        # Result:
        #   (old_mean, new_mean)
        updated_means = grouped_vectors.mapValues(
            lambda vectors_in_cluster: self.average_vectors(vectors_in_cluster)
        )

        # Step 4: collect as a dictionary so we can rebuild the full means list
        updated_means_dict = updated_means.collectAsMap()

        # Step 5: preserve the original order of means
        # If a mean got no points, keep it unchanged
        new_means = []
        for old_mean in means:
            if old_mean in updated_means_dict:
                new_means.append(updated_means_dict[old_mean])
            else:
                new_means.append(old_mean)

        # Step 6: compute total movement of cluster centers
        distance = self.euclidean_distance_arrays(means, new_means)

        if debug:
            print(f"Iteration: {iter_num}")
            print(f"  * current distance: {distance}")
            print(f"  * desired distance: {self.kmeans_eta}")
            print("  * means:")
            for old_mean, new_mean in zip(means, new_means):
                one_distance = self.euclidean_distance(old_mean, new_mean)
                print(
                    f"   {str(old_mean):>20s} ==> {str(new_mean):>20s}  "
                    f"distance: {one_distance:8.0f}"
                )

        # Step 7: stop or continue
        if self.converged(distance):
            return new_means

        if iter_num < self.kmeans_max_iterations:
            return self.kmeans(new_means, vectors, iter_num + 1, debug)

        if debug:
            print("Reached max iterations!")
        return new_means

    # -------------------------------------------------
    # K-means utilities
    # -------------------------------------------------

    def converged(self, distance: float) -> bool:
        return distance < self.kmeans_eta

    def euclidean_distance(self, v1: Tuple[int, int], v2: Tuple[int, int]) -> float:
        x_distance = float(v1[0] - v2[0]) * (v1[0] - v2[0])
        y_distance = float(v1[1] - v2[1]) * (v1[1] - v2[1])
        return x_distance + y_distance

    def euclidean_distance_arrays(
        self,
        a1: List[Tuple[int, int]],
        a2: List[Tuple[int, int]],
    ) -> float:
        assert len(a1) == len(a2)

        total_distance = 0.0

        for i in range(len(a1)):
            total_distance += self.euclidean_distance(a1[i], a2[i])

        return total_distance

    def find_closest(
        self,
        point: Tuple[int, int],
        centers: List[Tuple[int, int]],
    ) -> Tuple[int, int]:
        best_center = None
        best_distance = float("inf")

        for center in centers:
            distance = self.euclidean_distance(point, center)

            if distance < best_distance:
                best_distance = distance
                best_center = center

        assert best_center is not None
        return best_center

    def average_vectors(self, vectors: Iterable[Tuple[int, int]]) -> Tuple[int, int]:
        total_x = 0
        total_y = 0
        count = 0

        for x, y in vectors:
            total_x += x
            total_y += y
            count += 1

        average_x = total_x // count
        average_y = total_y // count

        return (average_x, average_y)

    # -------------------------------------------------
    # Displaying results
    # -------------------------------------------------

    def cluster_results(
        self,
        means: List[Tuple[int, int]],
        vectors: RDD[Tuple[LangIndex, HighScore]],
    ) -> List[Tuple[str, float, int, int]]:
        """
        Build human-readable summaries for each cluster.

        Final tuple:
            (dominant_language, dominant_percent, cluster_size, median_score)
        """

        # Step 1: assign each vector to the closest mean
        vectors_with_closest_mean = vectors.map(
            lambda vector: (self.find_closest(vector, means), vector)
        )

        # Step 2: group vectors by cluster center
        grouped_clusters = vectors_with_closest_mean.groupByKey()

        def summarize_one_cluster(
            item: Tuple[Tuple[int, int], Iterable[Tuple[LangIndex, HighScore]]]
        ) -> Tuple[str, float, int, int]:
            cluster_center, cluster_vectors_iterable = item

            cluster_vectors = list(cluster_vectors_iterable)
            cluster_size = len(cluster_vectors)

            # Count languages inside this cluster
            language_counts = {}

            # Keep all scores to compute the median
            scores = []

            for vector in cluster_vectors:
                scaled_language_index = vector[0]
                high_score = vector[1]

                # Recover the original language index
                language_index = scaled_language_index // self.lang_spread

                if language_index not in language_counts:
                    language_counts[language_index] = 0

                language_counts[language_index] += 1
                scores.append(high_score)

            # Find the most common language
            dominant_language_index = None
            dominant_language_count = 0

            for language_index, count in language_counts.items():
                if count > dominant_language_count:
                    dominant_language_index = language_index
                    dominant_language_count = count

            assert dominant_language_index is not None

            dominant_language = self.langs[dominant_language_index]
            dominant_percent = (dominant_language_count * 100.0) / cluster_size

            # Median score
            scores.sort()
            median_score = scores[cluster_size // 2]

            return (
                dominant_language,
                dominant_percent,
                cluster_size,
                median_score,
            )

        # Step 3: summarize each cluster
        summaries = grouped_clusters.map(summarize_one_cluster).collect()

        # Step 4: sort by median score
        summaries_sorted = sorted(summaries, key=lambda summary: summary[3])

        return summaries_sorted

    def print_results(self, results: List[Tuple[str, float, int, int]]) -> None:
        print("Resulting clusters:")
        print("  Score  Dominant language (%percent)  Questions")
        print("================================================")
        for lang, percent, size, score in results:
            print(f"{score:7d}  {lang:<17s} ({percent:<5.1f}%)      {size:7d}")