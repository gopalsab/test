package com.amazonaws.samples.appconfig.movies;

public class Movie {

    private long id;
    private final String movieName;
    private double rating;
    private String genre;
    private int year;
    private String description;

    public Movie(Long id, String movieName) {
        this.id = id;
        this.movieName = movieName;
        this.rating = 0.0;
        this.genre = "UNKNOWN";
        this.year = 2000;
        this.description = "No description available";
    }

    public Movie(Long id, String movieName, double rating, String genre, int year, String description) {
        this.id = id;
        this.movieName = movieName;
        this.rating = rating;
        this.genre = genre;
        this.year = year;
        this.description = description;
    }

    public long getId() {
        return this.id;
    }

    public long setId(int movieId){
        return this.id = movieId;
    }
    
    public String getMovieName() {
        return this.movieName;
    }
    
    // Legacy pattern: Use getTitle for consistency with workshop examples
    public String getTitle() {
        return this.movieName;
    }
    
    public double getRating() {
        return rating;
    }
    
    public void setRating(double rating) {
        this.rating = rating;
    }
    
    public String getGenre() {
        return genre;
    }
    
    public void setGenre(String genre) {
        this.genre = genre;
    }
    
    public int getYear() {
        return year;
    }
    
    public void setYear(int year) {
        this.year = year;
    }
    
    public String getDescription() {
        return description;
    }
    
    public void setDescription(String description) {
        this.description = description;
    }

    /**
     * Modern pattern: equals with pattern matching for instanceof
     * Replaces: Verbose equals method
     */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof Movie other)) return false;
        
        return java.util.Objects.equals(movieName, other.movieName) &&
               Double.compare(rating, other.rating) == 0 &&
               java.util.Objects.equals(genre, other.genre) &&
               year == other.year;
    }

    /**
     * Modern pattern: Objects.hash for hashCode
     * Replaces: Manual hashCode calculation
     */
    @Override
    public int hashCode() {
        return java.util.Objects.hash(movieName, rating, genre, year);
    }
    
    @Override
    public String toString() {
        return "Movie{" +
                "id=" + id +
                ", movieName='" + movieName + '\'' +
                ", rating=" + rating +
                ", genre='" + genre + '\'' +
                ", year=" + year +
                ", description='" + description + '\'' +
                '}';
    }
}