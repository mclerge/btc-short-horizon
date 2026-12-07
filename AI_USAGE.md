# AI usage

## Where I used it

I coded this project with Claude (Claude Code), organised as AI agents in my "Idea" framework: one agent writes the
code and the analysis, and a second agent checks that code independently, without the first one's reasoning. Then I
check it myself: I rerun the notebook, read the outputs, and only keep a sentence if its number is in a printed
output. Claude wrote most of the collector, the research package, the tests and the first drafts of the notebook
text and of this repo's documentation.

## Where I chose not to

The ideas are mine: the research question (forced against voluntary moves), the features worth testing, what to
check next. I read the code Claude wrote and corrected it where needed, and I made the decisions in `DECISIONS.md`.
The research question, the data split and the test rules were written there before the results they govern. Two
later decisions, keeping `basis_dev` in the final model and calling the liquidation result "not shown", were taken
after seeing the results and are logged as such. The evaluation days were read once, on 7 Dec, by code committed before.

## Where it led me wrong, and how I caught it

The clearest case is the **liquidation control rule** (notebook 5.1). I wanted to compare each liquidation with
control seconds that had no liquidation in the 60 s *before* them, which is known at the time. Claude helped me write
and code the rule, but took ±60 s instead: "at least 60 s from any liquidation", before *or after*. That wording went
into the plan in `DECISIONS.md` and into the code, I did not see the difference at first, and the effect looked
strong. But "after" chooses the controls on their own future: a big rise that goes on triggers liquidations
and leaves the control set, while a rise that comes back stays in it. A placebo on a random walk, where liquidations
do nothing by construction, gave +1.6 bp, about as much as the real data at the time. With controls chosen on the
past only, the effect fell to +0.91 bp (p 0.10) on the data I had then; in the final notebook, +1.97 bp (p 0.017)
against +3.38 bp with the ±60 s rule, still short of the threshold fixed beforehand. I fixed the rule, added a test
that fails if controls depend on what follows them, logged the correction in `DECISIONS.md`, and kept both versions
in the notebook.

The same double check caught smaller errors: a crossed Coinbase book in my collector, and statements in drafts that
did not match the outputs, which I corrected against the printed numbers.
