# Java 1.8 to Java 21 Migration with Gradle

## Objective
Migrate a Java application from version 1.8 to 21, including all first-party and third-party dependencies, ensuring the application and all tests build and run successfully.

## Summary

This transformation modernizes a Gradle application across multiple dimensions: upgrade the Java runtime from version 8 to 21, migrate Spring Boot from 2.x to 3.x, update all project dependencies including AWS SDK, logging frameworks, testing libraries, and third-party dependencies to their latest versions, replace all deprecated APIs with recommended modern alternatives, refactor data classes to use records where appropriate, convert traditional switch statements to switch expressions, replace multi-line string concatenations with text blocks, transform imperative loops and manual iterations into functional stream operations, replace anonymous classes with lambda expressions and method references, adopt Optional for null safety, modernize equals/hashCode implementations, replace legacy collection operations with modern APIs, and validate the transformation through comprehensive build verification and test execution to ensure functional equivalence and improved code quality.

## Entry Criteria

1. The application must be a Gradle-based project with a valid `build.gradle` file at the project root
2. The project must currently use Java 8 (sourceCompatibility set to 1.8) as the source and target compilation version
3. The project must use Spring Boot version 2.x as indicated by the Spring Boot Gradle plugin version
4. Both Java 8 and Java 21 JDKs must be installed and available on the system (verify with `java -version` and checking JAVA_HOME or using tools like SDKMAN or jenv)
5. The project must have a Git repository initialized (`.git` directory exists) to enable version control during migration
6. The application must successfully build with `./gradlew clean build` using Java 8 without compilation errors
7. All existing test cases must pass when executed with `./gradlew test` using Java 8 to establish a baseline
8. Gradle version 7.6 or higher must be installed (required for Java 21 support)
9. The project should have no uncommitted changes or should be in a clean Git state before starting the transformation
10. All project dependencies must be resolvable from Maven Central or configured repositories

## Implementation Steps

### Phase 1: Pre-Migration Preparation and Environment Setup

1. **Verify Java Installations and Environment**
   - Verify Java 8 is available: `java -version` (should show version 1.8.x)
   - Verify Java 21 is available: Check with SDKMAN (`sdk list java`), jenv (`jenv versions`), or direct path check
   - Verify Gradle version: `./gradlew --version` (must be 7.6 or higher)
   - Record current JAVA_HOME setting for reference

2. **Establish Baseline with Java 8**
   - Ensure currently using Java 8: `export JAVA_HOME=$(/usr/libexec/java_home -v 1.8)` (macOS) or equivalent for your OS
   - Clean build with Java 8: `./gradlew clean build`
   - Run all tests with Java 8: `./gradlew test`
   - Verify all tests pass and record test count and results as baseline
   - Generate test coverage report if available: `./gradlew test jacocoTestReport`

3. **Create Git Branch for Transformation**
   - Check current Git status: `git status` (ensure working directory is clean)
   - Create and switch to new migration branch: `git checkout -b migrate-java21-spring-boot-3x`
   - Verify branch creation: `git branch --show-current`

4. **Document Current State**
   - Record current Spring Boot version from `build.gradle` (e.g., 2.0.5.RELEASE)
   - List all current dependencies and their versions: `./gradlew dependencies > dependencies-before.txt`
   - Record current project structure and module layout
   - Document any custom build plugins and their configurations

### Phase 2: Update Gradle Build Configuration

5. **Update Java Version Property**
   - Open `build.gradle` in editor
   - Locate `sourceCompatibility` and `targetCompatibility` settings (currently set to 1.8)
   - Replace with:
     ```gradle
     sourceCompatibility = '21'
     targetCompatibility = '21'
     ```
   - Or use the Java toolchain feature for better control:
     ```gradle
     java {
         toolchain {
             languageVersion = JavaLanguageVersion.of(21)
         }
     }
     ```

6. **Upgrade Spring Boot Version**
   - Locate the Spring Boot plugin declaration in `build.gradle`
   - Update version from `2.0.5.RELEASE` to `3.2.1` (or latest stable 3.x version)
   - Note: Spring Boot 3.x requires Java 17 minimum, so Java 21 is compatible
   - Example:
     ```gradle
     plugins {
         id 'org.springframework.boot' version '3.2.1'
         id 'io.spring.dependency-management' version '1.1.4'
         id 'java'
     }
     ```

7. **Update AWS SDK Version**
   - Locate the dependency management section with AWS SDK BOM
   - Update `software.amazon.awssdk:bom` version from `2.14.27` to `2.20.0` or later
   - This ensures compatibility with Spring Boot 3.x and Java 21
   - Example:
     ```gradle
     dependencyManagement {
         imports {
             mavenBom 'software.amazon.awssdk:bom:2.20.0'
         }
     }
     ```

8. **Update Testing Framework Dependencies**
   - Remove JUnit 4 dependency (old `junit:junit:4.13.1`)
   - JUnit 5 (Jupiter) is included by default in `spring-boot-starter-test` for Spring Boot 3.x
   - Remove deprecated `mockito-all` dependency (version 1.10.19)
   - Mockito core is included in `spring-boot-starter-test`
   - Update test dependencies section to remove explicit JUnit 4 and Mockito 1.x entries
   - Ensure `useJUnitPlatform()` is configured in the test task:
     ```gradle
     test {
         useJUnitPlatform()
     }
     ```

9. **Update Logging Dependencies**
   - Update Log4j from version `2.13.3` to `2.21.0` or later (addresses security vulnerabilities)
   - Alternatively, consider migrating to Logback (Spring Boot 3.x default) by removing Log4j dependencies
   - If keeping Log4j, update both `log4j-api` and `log4j-core`:
     ```gradle
     dependencies {
         implementation 'org.apache.logging.log4j:log4j-api:2.21.0'
         implementation 'org.apache.logging.log4j:log4j-core:2.21.0'
     }
     ```

10. **Update Other Third-Party Dependencies**
    - Update `org.json:json` from version `20200518` to `20231013` or latest
    - Update `javax.validation:validation-api` from `2.0.1.Final` to `jakarta.validation:jakarta.validation-api:3.0.2`
    - Note: Spring Boot 3.x uses Jakarta EE 9+ which changed package namespace from `javax.*` to `jakarta.*`
    - Update any other third-party libraries to versions compatible with Java 21 and Spring Boot 3.x
    - Run `./gradlew dependencyUpdates` (if using the Gradle Versions plugin) to identify available updates

11. **Update Multi-Module Dependencies (if applicable)**
    - Locate `movie-service-utils` module build file at `movie-service-utils/build.gradle`
    - Update Java version consistently across all modules
    - Update any module-specific dependencies to compatible versions
    - Ensure inter-module dependency versions are aligned

### Phase 3: Migrate from javax.* to jakarta.* Namespace

12. **Update Import Statements**
    - Search project for all `javax.` imports: `find src -name "*.java" -exec grep -l "import javax\." {} \;`
    - Replace `javax.validation` with `jakarta.validation` in all Java files
    - Replace `javax.persistence` with `jakarta.persistence` if used
    - Replace `javax.servlet` with `jakarta.servlet` if used
    - Update file `MoviesController.java`:
      - Change `import javax.validation.Valid;` to `import jakarta.validation.Valid;`
    - Perform project-wide search and replace: `javax.` → `jakarta.` for relevant packages

13. **Update Annotation References**
    - Review all validation annotations (`@Valid`, `@NotNull`, `@Size`, etc.)
    - Ensure they import from `jakarta.validation.constraints.*` instead of `javax.validation.constraints.*`
    - Update any custom validation annotations or validators

### Phase 4: Replace Deprecated Spring Boot APIs

14. **Update Spring Configuration Classes**
    - Review all `@Configuration` classes for deprecated methods
    - Replace deprecated `WebSecurityConfigurerAdapter` with SecurityFilterChain bean pattern if security is configured
    - Update any deprecated Spring Boot actuator endpoints configuration
    - Review and update any custom auto-configuration classes

15. **Update Spring Boot Properties**
    - Review `application.properties` or `application.yml` for deprecated properties
    - Common changes in Spring Boot 3.x:
      - `spring.jpa.hibernate.use-new-id-generator-mappings` removed
      - `spring.mvc.throw-exception-if-no-handler-found` behavior changed
      - Review Spring Boot 3.0 migration guide for complete list
    - Update property names according to Spring Boot 3.x standards

16. **Update RestController and RequestMapping**
    - Review all `@RestController` classes for deprecated patterns
    - File: `MoviesController.java`
    - Replace deprecated `RequestMethod.POST` constant with `@PostMapping` annotation
    - Change `@RequestMapping(value = "/movies/{movie}/edit", method = POST)` 
    - To: `@PostMapping("/movies/{movie}/edit")`
    - Update path variable naming to match method parameters correctly

### Phase 5: Modernize Java Code with Records

17. **Identify Data Classes Suitable for Records**
    - Review classes that are primarily data carriers with fields, constructors, getters, equals, hashCode, toString
    - File: `Movie.java` - candidate for record conversion
    - File: `ConfigurationKey.java` - candidate for record conversion
    - File: `ConfigurationCacheItem.java` - candidate for record conversion if it's a simple data holder

18. **Convert Movie Class to Record**
    - File: `Movie.java`
    - Original class has: id, movieName, rating, genre, year, description fields
    - Note: Movie has both final (movieName) and mutable (rating, genre, year, description) fields
    - Decision: Keep as class if mutability is required, or redesign as immutable record with builder pattern
    - If converting to record (immutable design):
      ```java
      public record Movie(
          long id,
          String movieName,
          double rating,
          String genre,
          int year,
          String description
      ) {
          // Compact constructor for validation
          public Movie {
              if (movieName == null || movieName.isBlank()) {
                  throw new IllegalArgumentException("Movie name cannot be null or empty");
              }
              if (rating < 0.0 || rating > 10.0) {
                  throw new IllegalArgumentException("Rating must be between 0.0 and 10.0");
              }
          }
          
          // Additional convenience methods
          public String getTitle() {
              return movieName;
          }
          
          // Factory methods for common cases
          public static Movie withBasicInfo(Long id, String movieName) {
              return new Movie(id, movieName, 0.0, "UNKNOWN", 2000, "No description available");
          }
      }
      ```
    - Remove manual equals(), hashCode(), toString() implementations (auto-generated by record)
    - Update all instantiation points to use record constructor or factory methods

19. **Convert ConfigurationKey to Record**
    - File: `com/amazonaws/samples/appconfig/model/ConfigurationKey.java`
    - Convert to immutable record:
      ```java
      public record ConfigurationKey(
          String application,
          String environment,
          String config
      ) {
          public ConfigurationKey {
              Objects.requireNonNull(application, "Application cannot be null");
              Objects.requireNonNull(environment, "Environment cannot be null");
              Objects.requireNonNull(config, "Config cannot be null");
          }
      }
      ```

20. **Update Code References to Records**
    - Update all code that creates Movie instances to use new record constructor or factory methods
    - Update code that relied on setters (if Movie becomes immutable) to create new instances instead
    - File: `MoviesController.java` - update Movie array initialization and Movie creation
    - File: `MovieAnalyticsService.java` - update any Movie manipulation code
    - Ensure test files are updated accordingly

### Phase 6: Modernize Switch Statements to Switch Expressions

21. **Identify Traditional Switch Statements**
    - File: `MovieAnalyticsService.java`
    - Method: `getGenreDescription(String genre)` - uses traditional switch with break statements
    - Search for pattern: `switch (.*) {\n.*case.*:\n.*break;` to find all traditional switches

22. **Convert Switch Statements to Switch Expressions**
    - File: `MovieAnalyticsService.java`, method `getGenreDescription`
    - Original pattern:
      ```java
      String description;
      switch (genre) {
          case "ACTION":
              description = "High-energy entertainment with thrilling sequences";
              break;
          // ... more cases
          default:
              description = "General entertainment";
              break;
      }
      return description;
      ```
    - Modern switch expression:
      ```java
      return switch (genre) {
          case "ACTION" -> "High-energy entertainment with thrilling sequences";
          case "COMEDY" -> "Humorous and light-hearted entertainment";
          case "DRAMA" -> "Serious and thought-provoking storytelling";
          case "HORROR" -> "Suspenseful and frightening entertainment";
          case "ROMANCE" -> "Love stories and romantic relationships";
          default -> "General entertainment";
      };
      ```
    - Note: Switch expression returns value directly, no break statements needed
    - Remove the `description` variable declaration

23. **Apply Pattern Matching in Switch (Java 21 Feature)**
    - Review code for instanceof checks followed by casting
    - Example pattern in `MovieUtilities.processMovieData`:
      ```java
      if (movie instanceof Movie) {
          Movie m = (Movie) movie;
          // use m
      }
      ```
    - Convert to pattern matching:
      ```java
      if (movie instanceof Movie m) {
          // use m directly
      }
      ```
    - For switch with type patterns (Java 21):
      ```java
      return switch (obj) {
          case Movie m -> processMovie(m);
          case String s -> processString(s);
          case null -> "null value";
          default -> "unknown type";
      };
      ```

### Phase 7: Replace String Concatenation with Text Blocks

24. **Identify Multi-line String Concatenations**
    - File: `MovieUtilities.java`
    - Method: `generateMovieHtml(Movie movie)` - uses multi-line concatenation with `\n`
    - Method: `generateMovieJson(Movie movie)` - uses manual JSON string building
    - File: `MoviesController.java`
    - Method: `welcome()` - HTML string building with StringBuilder

25. **Convert HTML Generation to Text Blocks**
    - File: `MovieUtilities.java`, method `generateMovieHtml`
    - Original:
      ```java
      return "<div class=\"movie\">\n" +
             "  <div class=\"header\">\n" +
             "    <h2>" + movie.getTitle() + "</h2>\n" +
             // ... more concatenation
      ```
    - Modern text block with string formatting:
      ```java
      return """
          <div class="movie">
            <div class="header">
              <h2>%s</h2>
              <span class="rating">★ %.1f</span>
            </div>
            <div class="content">
              <p class="genre">Genre: %s</p>
              <p class="description">%s</p>
            </div>
          </div>
          """.formatted(movie.getTitle(), movie.getRating(), 
                       movie.getGenre(), movie.getDescription());
      ```
    - Note: Text blocks automatically handle indentation and escape sequences

26. **Convert JSON Generation to Text Blocks**
    - File: `MovieUtilities.java`, method `generateMovieJson`
    - Convert to text block:
      ```java
      return """
          {
            "title": "%s",
            "rating": %.1f,
            "genre": "%s",
            "description": "%s",
            "year": %d
          }
          """.formatted(movie.getTitle(), movie.getRating(), 
                       movie.getGenre(), movie.getDescription(), movie.getYear());
      ```

27. **Convert Welcome HTML to Text Block**
    - File: `MoviesController.java`, method `welcome()`
    - Replace StringBuilder pattern with text block
    - Convert to text block with embedded formatting for dynamic content
    - Maintain HTML structure but improve readability

### Phase 8: Transform Imperative Loops to Functional Stream Operations

28. **Convert Filtering and Mapping Loops**
    - File: `MovieAnalyticsService.java`, method `getHighRatedMovieTitles`
    - Original imperative pattern:
      ```java
      List<String> result = new ArrayList<>();
      for (Movie movie : movies) {
          if (movie.getRating() > 4.0) {
              result.add(movie.getTitle().toUpperCase());
          }
      }
      return result;
      ```
    - Modern stream operation:
      ```java
      return movies.stream()
          .filter(movie -> movie.getRating() > 4.0)
          .map(movie -> movie.getTitle().toUpperCase())
          .toList();
      ```
    - Use `.toList()` (Java 16+) instead of `.collect(Collectors.toList())`

29. **Convert Counting Loops to Stream Count**
    - File: `MovieAnalyticsService.java`, method `countMoviesByGenre`
    - Original:
      ```java
      int count = 0;
      for (Movie movie : movies) {
          if (movie.getGenre().equals(genre)) {
              count++;
          }
      }
      return count;
      ```
    - Modern:
      ```java
      return (int) movies.stream()
          .filter(movie -> movie.getGenre().equals(genre))
          .count();
      ```

30. **Convert String Building to Stream Joining**
    - File: `MovieAnalyticsService.java`, method `generateMovieReport`
    - Replace StringBuffer with stream joining:
      ```java
      return movies.stream()
          .map(movie -> """
              Title: %s
              Rating: %.1f
              Genre: %s
              ---
              """.formatted(movie.getTitle(), movie.getRating(), movie.getGenre()))
          .collect(Collectors.joining());
      ```

31. **Convert Complex Multi-Loop Operations to Stream Pipeline**
    - File: `MovieAnalyticsService.java`, method `getAverageRatingByGenre`
    - Original uses two loops: one to group, one to calculate averages
    - Modern stream with Collectors.groupingBy:
      ```java
      return movies.stream()
          .collect(Collectors.groupingBy(
              Movie::getGenre,
              Collectors.averagingDouble(Movie::getRating)
          ));
      ```

32. **Simplify String Concatenation Loop**
    - File: `MovieUtilities.java`, method `createMovieList`
    - Original uses string concatenation in loop (performance issue)
    - Modern approach:
      ```java
      return movies.stream()
          .map(movie -> "%s (%d)".formatted(movie.getTitle(), movie.getYear()))
          .collect(Collectors.joining(", "));
      ```

33. **Convert Nested Loops to FlatMap**
    - File: `MovieAnalyticsService.java`, method `findMoviesWithSimilarRatings`
    - Original uses nested loops with manual duplicate prevention
    - Modern approach with streams and distinct:
      ```java
      return movies.stream()
          .filter(movie -> Math.abs(movie.getRating() - targetRating) <= tolerance)
          .map(Movie::getTitle)
          .distinct()
          .toList();
      ```

### Phase 9: Replace Anonymous Classes with Lambda Expressions

34. **Identify Anonymous Class Implementations**
    - File: `MovieAnalyticsService.java`, method `sortMoviesByRating`
    - Uses anonymous Comparator implementation
    - Search pattern: `new Comparator<.*>() {` to find all anonymous comparators

35. **Convert Comparator Anonymous Class to Lambda**
    - Original pattern:
      ```java
      Collections.sort(sortedMovies, new Comparator<Movie>() {
          @Override
          public int compare(Movie m1, Movie m2) {
              return Double.compare(m2.getRating(), m1.getRating());
          }
      });
      ```
    - Lambda expression:
      ```java
      sortedMovies.sort((m1, m2) -> Double.compare(m2.getRating(), m1.getRating()));
      ```
    - Method reference (even better):
      ```java
      return movies.stream()
          .sorted(Comparator.comparingDouble(Movie::getRating).reversed())
          .toList();
      ```

36. **Replace Collections.sort with List.sort**
    - Replace static `Collections.sort(list, comparator)` calls
    - With instance method: `list.sort(comparator)`
    - Or better: use Stream API for immutable sorted results

### Phase 10: Adopt Optional for Null Safety

37. **Identify Manual Null Checking Patterns**
    - File: `MovieAnalyticsService.java`, method `getMovieDescription`
    - Uses traditional if-null pattern
    - Search for patterns: `if (.*!= null)`

38. **Convert to Optional Pattern**
    - Original:
      ```java
      if (movie != null && movie.getDescription() != null) {
          return movie.getDescription();
      } else {
          return "No description available";
      }
      ```
    - Modern Optional:
      ```java
      return Optional.ofNullable(movie)
          .map(Movie::getDescription)
          .orElse("No description available");
      ```

39. **Apply Optional in Method Signatures**
    - Consider updating methods that may return null to return `Optional<T>`
    - Example: `Optional<Movie> findMovieById(long id)`
    - Update callers to use Optional methods: `ifPresent()`, `orElse()`, `orElseThrow()`

### Phase 11: Modernize Equals and HashCode

40. **Replace Manual Equals Implementation**
    - File: `Movie.java` (if not converted to record)
    - Original: verbose manual null checking
    - Modern using `Objects.equals()`:
      ```java
      @Override
      public boolean equals(Object obj) {
          if (this == obj) return true;
          if (!(obj instanceof Movie other)) return false;
          return Objects.equals(movieName, other.movieName)
              && Double.compare(rating, other.rating) == 0
              && Objects.equals(genre, other.genre)
              && year == other.year;
      }
      ```
    - Note: Uses pattern matching for instanceof (Java 16+)

41. **Replace Manual HashCode Implementation**
    - Modern using `Objects.hash()`:
      ```java
      @Override
      public int hashCode() {
          return Objects.hash(movieName, rating, genre, year);
      }
      ```

### Phase 12: Remove Raw Types and Improve Generic Usage

42. **Identify Raw Type Usage**
    - File: `MovieUtilities.java`, method `processMovieData`
    - Uses raw `List` without type parameters
    - Has `@SuppressWarnings("rawtypes")` annotation

43. **Add Proper Generic Types**
    - Original:
      ```java
      @SuppressWarnings("rawtypes")
      public List processMovieData(List movies) {
          List results = new ArrayList();
          for (Object movie : movies) {
              if (movie instanceof Movie) {
                  Movie m = (Movie) movie;
                  // ...
              }
          }
      }
      ```
    - Modern with generics:
      ```java
      public List<Movie> processMovieData(List<Movie> movies) {
          return movies.stream()
              .filter(movie -> movie.getRating() > 3.0)
              .toList();
      }
      ```
    - Remove @SuppressWarnings annotation

### Phase 13: Update Test Framework from JUnit 4 to JUnit 5

44. **Update Test Class Annotations**
    - Find all test files in `src/test/java` directory
    - Files: `MovieTest.java`, `MathTest.java`, `MoviesControllerTest.java`, `MockTest.java`
    - Replace JUnit 4 imports with JUnit 5 Jupiter imports:
      - `import org.junit.Test;` → `import org.junit.jupiter.api.Test;`
      - `import org.junit.Before;` → `import org.junit.jupiter.api.BeforeEach;`
      - `import org.junit.After;` → `import org.junit.jupiter.api.AfterEach;`
      - `import org.junit.BeforeClass;` → `import org.junit.jupiter.api.BeforeAll;`
      - `import org.junit.AfterClass;` → `import org.junit.jupiter.api.AfterAll;`

45. **Update Test Assertions**
    - Replace JUnit 4 assertions with JUnit 5 assertions:
      - `import static org.junit.Assert.*;` → `import static org.junit.jupiter.api.Assertions.*;`
    - Update assertion method calls (most have same names, but parameter order may differ)
    - JUnit 5 puts optional message parameter last: `assertEquals(expected, actual, "message")`

46. **Update Mockito Usage**
    - Replace `@RunWith(MockitoJUnitRunner.class)` with `@ExtendWith(MockitoExtension.class)`
    - Import: `import org.mockito.junit.jupiter.MockitoExtension;`
    - Mockito annotations remain the same: `@Mock`, `@InjectMocks`, `@Spy`

47. **Update Test Lifecycle Methods**
    - Change method visibility: JUnit 5 allows package-private or private test methods (no need for public)
    - Remove `public` modifier from test methods if desired
    - Update `@Before` to `@BeforeEach`, `@After` to `@AfterEach`

48. **Update Test Assumptions**
    - Replace `org.junit.Assume` with `org.junit.jupiter.api.Assumptions`
    - `assumeTrue()`, `assumeFalse()`, `assumingThat()` syntax remains similar

### Phase 14: Modernize Collection Factory Methods

49. **Replace Manual List Initialization**
    - Find patterns like: `Arrays.asList(...)` for immutable lists
    - Replace with: `List.of(...)` (Java 9+)
    - Example in `MoviesController.java`:
      - `List<Movie> movieList = Arrays.asList(PAIDMOVIES);`
      - Replace with: `List<Movie> movieList = List.of(PAIDMOVIES);`
    - Note: `List.of()` creates immutable lists; use `new ArrayList<>(List.of(...))` if mutability needed

50. **Use Map.of() and Set.of() Factory Methods**
    - Replace manual map initialization with `Map.of()` for small immutable maps
    - Replace manual set initialization with `Set.of()` for immutable sets

### Phase 15: Switch to Java 21 Runtime and Build Verification

51. **Switch JAVA_HOME to Java 21**
    - macOS: `export JAVA_HOME=$(/usr/libexec/java_home -v 21)`
    - Linux: `export JAVA_HOME=/path/to/java-21`
    - Windows: `set JAVA_HOME=C:\path\to\java-21`
    - Or use SDKMAN: `sdk use java 21.0.x-tem`
    - Or use jenv: `jenv shell 21`
    - Verify: `java -version` should show version 21.x

52. **Clean Previous Build Artifacts**
    - Remove previous build outputs: `./gradlew clean`
    - Delete `.class` files and build directories
    - Clear IDE caches if using IntelliJ IDEA, Eclipse, or VS Code

53. **Perform Initial Build with Java 21**
    - Run: `./gradlew clean compileJava`
    - Review compilation errors and warnings
    - Address any Java 21-specific compilation issues
    - Common issues:
      - Deprecated APIs removed in Java 21
      - Stricter generic type checking
      - Module system conflicts

54. **Run Full Build**
    - Execute: `./gradlew clean build`
    - Verify successful compilation of main and test sources
    - Check for deprecation warnings and address them
    - Review build output for any skipped tests or failures

55. **Execute All Tests with Java 21**
    - Run: `./gradlew test`
    - Verify all tests pass with Java 21 runtime
    - Compare test count with baseline from step 2
    - Investigate and fix any test failures
    - Review test execution time (may improve with performance enhancements)

### Phase 16: Documentation and Finalization

56. **Update Project Documentation**
    - Update README.md with new Java 21 and Spring Boot 3.x requirements
    - Document new build instructions: minimum Gradle version, Java version
    - Update setup instructions for developers
    - Document any API changes or breaking changes

57. **Create Migration Summary Document**
    - List all dependencies updated with version numbers
    - Document API changes and their impact
    - List all code modernizations applied
    - Document any known issues or limitations
    - Include rollback procedure if needed

58. **Commit Changes to Git**
    - Review all changes: `git status` and `git diff`
    - Stage all changes: `git add .`
    - Commit with descriptive message:
      ```
      git commit -m "Migrate to Java 21 and Spring Boot 3.x with modern language features
      
      - Upgrade Java from 8 to 21
      - Upgrade Spring Boot from 2.0.5 to 3.2.1
      - Migrate javax.* to jakarta.* namespace
      - Update all dependencies to latest compatible versions
      - Convert data classes to records
      - Replace switch statements with switch expressions
      - Implement text blocks for multi-line strings
      - Transform imperative loops to stream operations
      - Replace anonymous classes with lambdas
      - Adopt Optional for null safety
      - Update tests from JUnit 4 to JUnit 5
      - Apply modern Java 21 features"
      ```
    - Push to remote: `git push origin migrate-java21-spring-boot-3x`

## Validation / Exit Criteria

1. The project `build.gradle` must have `sourceCompatibility = '21'` and `targetCompatibility = '21'` set
2. The project `build.gradle` must use Spring Boot version 3.2.1 or later (3.x series)
3. The JAVA_HOME environment variable must be set to Java 21 runtime
4. Running `java -version` must show Java version 21.x
5. All `javax.*` imports must be replaced with corresponding `jakarta.*` imports in the codebase
6. All third-party dependencies must be updated to versions compatible with Java 21 and Spring Boot 3.x
7. JUnit 4 dependencies must be removed and replaced with JUnit 5 (Jupiter) framework
8. At least one data class must be converted to a Java record with automatic equals/hashCode/toString
9. At least one traditional switch statement must be converted to a switch expression
10. At least one multi-line string concatenation must be replaced with a text block
11. At least three imperative loops must be converted to functional stream operations with filter, map, or collect
12. At least one anonymous class must be replaced with a lambda expression or method reference
13. At least one manual null check must be replaced with Optional usage
14. Manual equals() and hashCode() methods using primitive comparisons must be replaced with Objects.equals() and Objects.hash()
15. Raw type usage must be eliminated and replaced with proper generic types
16. The command `./gradlew clean build` must complete successfully with Java 21 without compilation errors
17. The command `./gradlew test` must execute all tests successfully with Java 21, with test count matching or exceeding baseline
18. All test classes must use JUnit 5 annotations (@Test, @BeforeEach, etc.) instead of JUnit 4
19. The application must start successfully when run with `./gradlew bootRun` using Java 21
20. All REST endpoints must remain functional and return expected responses (test via `/`, `/movies/getMovies`, `/movies/analytics/*` endpoints)
21. No deprecated API warnings should remain in the build output for Spring Boot 3.x and Java 21
22. The Git branch `migrate-java21-spring-boot-3x` must exist with all changes committed
23. Project documentation (README.md) must be updated to reflect Java 21 and Spring Boot 3.x requirements
24. Code quality metrics (test coverage, static analysis) must meet or exceed baseline measurements
25. The transformation must maintain functional equivalence - all application features work as before
26. A comprehensive migration summary document must be created documenting all changes, updated dependencies, and validation results

---

**Reference Documentation:**
- Spring Boot 3.0 Migration Guide: https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-3.0-Migration-Guide
- Java 21 Release Notes: https://openjdk.org/projects/jdk/21/
- Jakarta EE 9 Namespace Migration: https://jakarta.ee/specifications/platform/9/