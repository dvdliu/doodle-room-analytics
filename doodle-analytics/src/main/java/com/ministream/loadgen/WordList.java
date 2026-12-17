package com.ministream.loadgen;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/** A small word bank for simulated games, split into the same categories Doodle Room uses. */
final class WordList {

    static final String[] EASY = {
        "cat", "sun", "tree", "house", "car", "fish", "apple", "ball", "star", "moon",
        "dog", "cup", "hat", "boat", "cake", "chair", "flower", "bird", "key", "egg"
    };
    static final String[] MEDIUM = {
        "umbrella", "guitar", "rainbow", "castle", "penguin", "rocket", "snowman", "bicycle",
        "pumpkin", "octopus", "lighthouse", "volcano", "camera", "ladder", "spider", "dragon"
    };
    static final String[] HARD = {
        "procrastination", "gravity", "nostalgia", "democracy", "quarantine", "evolution",
        "jealousy", "photosynthesis", "inflation", "deja vu", "insomnia", "karma"
    };

    private WordList() {
    }

    static String categoryOf(String word) {
        if (contains(EASY, word)) return "easy";
        if (contains(MEDIUM, word)) return "medium";
        if (contains(HARD, word)) return "hard";
        return "custom";
    }

    /** One word from each category in a random order, like a typical set of three options. */
    static List<String> pickOptions(Random rng) {
        List<String> options = new ArrayList<>(List.of(
                EASY[rng.nextInt(EASY.length)],
                MEDIUM[rng.nextInt(MEDIUM.length)],
                HARD[rng.nextInt(HARD.length)]));
        java.util.Collections.shuffle(options, rng);
        return options;
    }

    /** Any word except the given one, for wrong guesses. */
    static String randomOther(Random rng, String word) {
        String[][] all = {EASY, MEDIUM, HARD};
        while (true) {
            String[] bank = all[rng.nextInt(all.length)];
            String candidate = bank[rng.nextInt(bank.length)];
            if (!candidate.equals(word)) return candidate;
        }
    }

    private static boolean contains(String[] words, String word) {
        for (String w : words) if (w.equals(word)) return true;
        return false;
    }
}
