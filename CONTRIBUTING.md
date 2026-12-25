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

Each class in `src/test/java/com/sidhvik/flashkv/test` has a `run()` method that calls its cases. Add your case to the class that fits and call it from `run()`. A new class also needs a line in `TestRunner`.

## License

Your contribution is released under the [MIT License](LICENSE).
