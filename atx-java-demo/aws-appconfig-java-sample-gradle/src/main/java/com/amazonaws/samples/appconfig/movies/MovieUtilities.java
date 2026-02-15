package com.amazonaws.samples.appconfig.movies;

import java.util.*;
import java.io.*;

/**
 * Utility class with legacy patterns for file handling and data processing.
 */
public class MovieUtilities {
    
    /**
     * Legacy pattern: Raw types usage
     * Should be transformed to: Proper generics
     */
    @SuppressWarnings("rawtypes")
    public List processMovieData(List movies) {
        List results = new ArrayList();
        for (Object movie : movies) {
            // Process movie data
            if (movie instanceof Movie) {
                Movie m = (Movie) movie;
                if (m.getRating() > 3.0) {
                    results.add(m);
                }
            }
        }
        return results;
    }
    
    /**
     * Legacy pattern: Try-catch without try-with-resources
     * Should be transformed to: Try-with-resources
     */
    public String readMovieDataFromFile(String filename) {
        FileReader reader = null;
        BufferedReader bufferedReader = null;
        try {
            reader = new FileReader(filename);
            bufferedReader = new BufferedReader(reader);
            StringBuilder content = new StringBuilder();
            String line;
            while ((line = bufferedReader.readLine()) != null) {
                content.append(line).append("\n");
            }
            return content.toString();
        } catch (IOException e) {
            throw new RuntimeException("Error reading file: " + filename, e);
        } finally {
            if (bufferedReader != null) {
                try {
                    bufferedReader.close();
                } catch (IOException e) {
                    System.err.println("Error closing BufferedReader: " + e.getMessage());
                }
            }
            if (reader != null) {
                try {
                    reader.close();
                } catch (IOException e) {
                    System.err.println("Error closing FileReader: " + e.getMessage());
                }
            }
        }
    }
    
    /**
     * Legacy pattern: Multi-line string concatenation
     * Should be transformed to: Text blocks (Java 15+)
     */
    public String generateMovieHtml(Movie movie) {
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
               </div>""".formatted(movie.getTitle(), movie.getRating(),
                       movie.getGenre(), movie.getDescription());
    }
    
    /**
     * Modern pattern: Text blocks with formatting
     * Replaces: Manual JSON-like string building
     */
    public String generateMovieJson(Movie movie) {
        return """
               {
                 "title": "%s",
                 "rating": %.1f,
                 "genre": "%s",
                 "description": "%s",
                 "year": %d
               }""".formatted(movie.getTitle(), movie.getRating(),
                       movie.getGenre(), movie.getDescription(), movie.getYear());
    }
    
    /**
     * Legacy pattern: Imperative style data validation
     * Should be transformed to: Functional validation with streams
     */
    public List<String> validateMovieData(List<Movie> movies) {
        return movies.stream()
                .flatMap(movie -> {
                    List<String> movieErrors = new ArrayList<>();
                    if (movie.getTitle() == null || movie.getTitle().trim().isEmpty()) {
                        movieErrors.add("Movie title cannot be empty");
                    }
                    if (movie.getRating() < 0.0 || movie.getRating() > 10.0) {
                        movieErrors.add("Movie rating must be between 0.0 and 10.0: " + movie.getTitle());
                    }
                    if (movie.getGenre() == null || movie.getGenre().trim().isEmpty()) {
                        movieErrors.add("Movie genre cannot be empty: " + movie.getTitle());
                    }
                    if (movie.getYear() < 1900 || movie.getYear() > 2030) {
                        movieErrors.add("Movie year seems invalid: " + movie.getTitle());
                    }
                    return movieErrors.stream();
                })
                .toList();
    }
    
    /**
     * Legacy pattern: Manual file writing with verbose exception handling
     * Should be transformed to: Modern file operations
     */
    public void writeMovieDataToFile(List<Movie> movies, String filename) {
        FileWriter writer = null;
        PrintWriter printWriter = null;
        
        try {
            writer = new FileWriter(filename);
            printWriter = new PrintWriter(writer);
            
            for (Movie movie : movies) {
                printWriter.println(movie.getTitle() + "," + 
                                  movie.getRating() + "," + 
                                  movie.getGenre() + "," + 
                                  movie.getYear());
            }
            
        } catch (IOException e) {
            throw new RuntimeException("Error writing to file: " + filename, e);
        } finally {
            if (printWriter != null) {
                printWriter.close();
            }
            if (writer != null) {
                try {
                    writer.close();
                } catch (IOException e) {
                    System.err.println("Error closing FileWriter: " + e.getMessage());
                }
            }
        }
    }
    
    /**
     * Legacy pattern: String concatenation in loops
     * Should be transformed to: StringBuilder or String.join
     */
    public String createMovieList(List<Movie> movies) {
        return movies.stream()
                .map(movie -> movie.getTitle() + " (" + movie.getYear() + ")")
                .collect(java.util.stream.Collectors.joining(", "));
    }
}