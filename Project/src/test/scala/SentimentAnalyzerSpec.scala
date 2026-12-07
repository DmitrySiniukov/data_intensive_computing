package Project

import org.scalatest.FunSuite

// Regression test for the label mapping in SentimentAnalyzer.toSentiment.
// Expected values mirror the existing implementation: CoreNLP's five
// sentiment classes (0-4) collapse into three labels, and any other value
// is rejected with a MatchError.
class SentimentAnalyzerSpec extends FunSuite {

  test("classes 0 and 1 map to NEGATIVE") {
    assert(SentimentAnalyzer.toSentiment(0) === "NEGATIVE")
    assert(SentimentAnalyzer.toSentiment(1) === "NEGATIVE")
  }

  test("class 2 maps to NEUTRAL") {
    assert(SentimentAnalyzer.toSentiment(2) === "NEUTRAL")
  }

  test("classes 3 and 4 map to POSITIVE") {
    assert(SentimentAnalyzer.toSentiment(3) === "POSITIVE")
    assert(SentimentAnalyzer.toSentiment(4) === "POSITIVE")
  }

  test("values outside 0-4 are rejected") {
    intercept[MatchError](SentimentAnalyzer.toSentiment(-1))
    intercept[MatchError](SentimentAnalyzer.toSentiment(5))
  }
}
