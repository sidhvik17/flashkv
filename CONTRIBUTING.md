# Contributing to FlashKV

FlashKV is a small LSM-tree store that is meant to be read as well as used. Clear code and good tests count for more than new features.

## Set up

You need Git and JDK 21 or newer, nothing else. Fork the repository, clone your fork, then run this in its folder.

Linux, macOS or Git Bash:

```bash
javac -d out $(find src -name '*.java')
java -cp out com.sidhvik.flashkv.test.TestRunner
```

Windows PowerShell:

```powershell
javac -d out (Get-ChildItem src -Recurse -Filter *.java).FullName
java -cp out com.sidhvik.flashkv.test.TestRunner
```

The tests take a few seconds. When everything is fine, the last line says that all test suites passed.

With Maven, `mvn package` runs the same `TestRunner` in its own JVM during the `test` phase and fails the build if a test fails. A failing test means no jar is built.

## Pick an issue

- Comment on the issue you want and wait until it is assigned to you. One open issue per person.
- An issue with no news for 7 days goes back to the pool.
- If there is no issue for your bug or idea, open one before you write code.

## Send a pull request

- Solve one issue per pull request and write `Fixes #<number>` in the description.
- A bug fix needs a test that fails without the fix. A feature needs tests for the normal case and the edge cases.
- Use only the JDK. FlashKV has no dependencies and stays that way.
- If you change a file format, say what happens to a store written by an older version.
- Follow the style of the code around your change and leave the rest of the file as it is.
- AI tools are allowed. Say what you used them for, and be ready to explain every line in review.

These are closed without a merge: typo or whitespace changes on their own, work on an issue assigned to someone else, copies of another pull request, and code its author cannot explain.

## Add a test

To run one or more suites after compiling, name them exactly:

```bash
java -cp out com.sidhvik.flashkv.test.TestRunner EntryTest WALTest
```

With no names, the runner runs every suite. An unknown name prints the available
names and exits with status 1 before any suite runs.

Each class in `src/test/java/com/sidhvik/flashkv/test` has a `run()` method that calls its cases. Add your case to the class that fits and call it from `run()`. A new class also needs a line in `TestRunner`.

## Social Winter of Code

FlashKV takes part in [Social Winter of Code](https://www.swoc.in/) Season 7, from 1 January to 30 March 2027. The issues are open to everybody, with or without the programme, and the rules above are the same for all.

If you take part:

- You must be registered there as a contributor by 31 December 2026, with the GitHub name you use here.
- Take an issue with the label `SWoC27` and say in your comment that you take part.
- Only merges within the season count. You can open your pull request earlier, but it is not merged before 1 January.
- When your pull request is merged, it gets the label `SWoC27` and one of `Easy`, `Medium` or `Hard`. The programme counts the points from these labels.

## License

Your contribution is released under the [MIT License](LICENSE).
