package com.amazonaws.samples.appconfig.movies;

import java.util.*;

/**
 * Service class demonstrating legacy patterns that need modernization.
 * This class contains intentionally outdated code patterns for workshop transformation.
 */
public class MovieAnalyticsService {
    
    /**
     * Modern pattern: Stream API with filter and map
     * Replaces: Traditional loops for filtering and mapping
     */
    public List<String> getHighRatedMovieTitles(List<Movie> movies) {
        return movies.stream()
                .filter(movie -> movie.getRating() > 4.0)
                .map(movie -> movie.getTitle().toUpperCase())
                .toList();
    }
    
    /**
     * Modern pattern: Stream count with filter
     * Replaces: Manual counting with loops
     */
    public int countMoviesByGenre(List<Movie> movies, String genre) {
        return (int) movies.stream()
                .filter(movie -> movie.getGenre().equals(genre))
                .count();
    }
    
    /**
     * Modern pattern: Stream joining with Collectors
     * Replaces: StringBuffer with loops
     */
    public String generateMovieReport(List<Movie> movies) {
        return movies.stream()
                .map(movie -> String.format("Title: %s%nRating: %.1f%nGenre: %s%n---%n",
                        movie.getTitle(), movie.getRating(), movie.getGenre()))
                .collect(java.util.stream.Collectors.joining());
    }
    
    /**
     * Modern pattern: Stream API with method reference for sorting
     * Replaces: Anonymous class Comparator
     */
    public List<Movie> sortMoviesByRating(List<Movie> movies) {
        return movies.stream()
                .sorted(Comparator.comparingDouble(Movie::getRating).reversed())
                .toList();
    }
    
    /**
     * Legacy pattern: Manual null checking instead of Optional
     * Should be transformed to: Optional usage
     */
    public String getMovieDescription(Movie movie) {
        if (movie != null && movie.getDescription() != null) {
            return movie.getDescription();
        } else {
            return "No description available";
        }
    }
    
    /**
     * Legacy pattern: Traditional switch statement
     * Should be transformed to: Switch expression (Java 14+)
     */
    public String getGenreDescription(String genre) {
        return switch (genre) {
            case "ACTION" -> "High-energy entertainment with thrilling sequences";
            case "COMEDY" -> "Humorous and light-hearted entertainment";
            case "DRAMA" -> "Serious and thought-provoking storytelling";
            case "HORROR" -> "Suspenseful and frightening entertainment";
            case "ROMANCE" -> "Love stories and romantic relationships";
            default -> "General entertainment";
        };
    }
    
    /**
     * Modern pattern: Single stream with groupingBy and averagingDouble
     * Replaces: Multiple loops for complex operations
     */
    public Map<String, Double> getAverageRatingByGenre(List<Movie> movies) {
        return movies.stream()
                .collect(java.util.stream.Collectors.groupingBy(
                        Movie::getGenre,
                        java.util.stream.Collectors.averagingDouble(Movie::getRating)
                ));
    }
    
    /**
     * Modern pattern: Stream with filter, map, and distinct
     * Replaces: Nested loops for finding relationships
     */
    public List<String> findMoviesWithSimilarRatings(List<Movie> movies, double targetRating, double tolerance) {
        return movies.stream()
                .filter(movie -> Math.abs(movie.getRating() - targetRating) <= tolerance)
                .map(Movie::getTitle)
                .distinct()
                .toList();
    }
}