package io.fginc.legio.console;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * Fake but plausible orders for the demo, the same for the same seed. Customers are people and
 * businesses built from name pools (several thousand combinations), each living in a city and
 * ordering mostly there; a few customers order often, most rarely. Cities are drawn by
 * population, amounts follow a log-normal law (median around 60 EUR, businesses spend more, a few
 * orders reach thousands), dates cover the year 2026 with a rush before Christmas.
 */
final class OrderGenerator {

    /** Year the order dates fall in. */
    static final int YEAR = 2026;

    private static final List<String> FIRST_NAMES = List.of(
            "Camille",
            "Léa",
            "Manon",
            "Chloé",
            "Emma",
            "Inès",
            "Jade",
            "Louise",
            "Alice",
            "Lina",
            "Rose",
            "Anna",
            "Juliette",
            "Zoé",
            "Mila",
            "Ambre",
            "Sarah",
            "Nathalie",
            "Isabelle",
            "Sylvie",
            "Catherine",
            "Valérie",
            "Sophie",
            "Christine",
            "Martine",
            "Céline",
            "Aurélie",
            "Hélène",
            "Mathilde",
            "Agathe",
            "Yasmine",
            "Fatou",
            "Lucas",
            "Hugo",
            "Louis",
            "Gabriel",
            "Arthur",
            "Jules",
            "Adam",
            "Raphaël",
            "Léo",
            "Nathan",
            "Thomas",
            "Théo",
            "Paul",
            "Maxime",
            "Antoine",
            "Nicolas",
            "Julien",
            "Philippe",
            "Pierre",
            "Alain",
            "Michel",
            "Éric",
            "Laurent",
            "Olivier",
            "Stéphane",
            "Christophe",
            "Sébastien",
            "Damien",
            "Mehdi",
            "Karim",
            "Youssef",
            "Mamadou",
            "Vincent",
            "Baptiste",
            "Clément",
            "Romain",
            "Quentin",
            "Bastien");

    private static final List<String> LAST_NAMES = List.of(
            "Martin",
            "Bernard",
            "Thomas",
            "Petit",
            "Robert",
            "Richard",
            "Durand",
            "Dubois",
            "Moreau",
            "Laurent",
            "Simon",
            "Michel",
            "Lefebvre",
            "Leroy",
            "Roux",
            "David",
            "Bertrand",
            "Morel",
            "Fournier",
            "Girard",
            "Bonnet",
            "Dupont",
            "Lambert",
            "Fontaine",
            "Rousseau",
            "Vincent",
            "Muller",
            "Lefèvre",
            "Faure",
            "André",
            "Mercier",
            "Blanc",
            "Guérin",
            "Boyer",
            "Garnier",
            "Chevalier",
            "François",
            "Legrand",
            "Gauthier",
            "Garcia",
            "Perrin",
            "Robin",
            "Clément",
            "Morin",
            "Nicolas",
            "Henry",
            "Roussel",
            "Mathieu",
            "Gautier",
            "Masson",
            "Marchand",
            "Duval",
            "Denis",
            "Dumont",
            "Marie",
            "Lemaire",
            "Noël",
            "Meyer",
            "Dufour",
            "Meunier",
            "Brun",
            "Blanchard",
            "Giraud",
            "Joly",
            "Rivière",
            "Lucas",
            "Brunet",
            "Gaillard",
            "Barbier",
            "Arnaud",
            "Martinez",
            "Gérard",
            "Roche",
            "Renard",
            "Schmitt",
            "Roy",
            "Leroux",
            "Colin",
            "Vidal",
            "Caron",
            "Picard",
            "Roger",
            "Fabre",
            "Aubert",
            "Lemoine",
            "Renaud",
            "Dumas",
            "Lacroix",
            "Olivier",
            "Philippe",
            "Bourgeois",
            "Pierre",
            "Benoît",
            "Rey",
            "Leclerc",
            "Payet",
            "Rolland",
            "Leclercq",
            "Guillaume",
            "Lecomte",
            "Lopez",
            "Jean",
            "Dupuy",
            "Guillot",
            "Hubert",
            "Berger",
            "Carpentier",
            "Sanchez",
            "Diallo",
            "Nguyen",
            "Benali",
            "Haddad",
            "Traoré",
            "Le Gall",
            "Le Goff",
            "Kerboriou",
            "Etcheverry");

    private static final List<String> TRADES = List.of(
            "Boulangerie",
            "Garage",
            "Pharmacie",
            "Cabinet",
            "Atelier",
            "Librairie",
            "Fromagerie",
            "Imprimerie",
            "Menuiserie",
            "Brasserie",
            "Hôtel",
            "Fleuriste",
            "Optique",
            "Studio",
            "Clinique vétérinaire",
            "Épicerie",
            "Cave",
            "Agence",
            "Transports",
            "Plomberie",
            "Électricité",
            "Pressing",
            "Salon",
            "Restaurant",
            "Bureau d’études",
            "Charcuterie",
            "Pâtisserie",
            "Couverture",
            "Paysages",
            "Domaine");

    private static final List<String> BUSINESS_SUFFIXES = List.of("", "", "", " & Fils", " et Associés", " SARL");

    /** Delivery cities with their population in thousands, the weight of the draw. */
    private static final List<City> CITIES = List.of(
            new City("Paris", 2100),
            new City("Marseille", 870),
            new City("Lyon", 520),
            new City("Toulouse", 500),
            new City("Nice", 345),
            new City("Nantes", 320),
            new City("Montpellier", 300),
            new City("Strasbourg", 290),
            new City("Bordeaux", 260),
            new City("Lille", 235),
            new City("Rennes", 225),
            new City("Reims", 180),
            new City("Toulon", 180),
            new City("Saint-Étienne", 173),
            new City("Le Havre", 166),
            new City("Grenoble", 158),
            new City("Dijon", 158),
            new City("Angers", 157),
            new City("Villeurbanne", 155),
            new City("Nîmes", 148),
            new City("Clermont-Ferrand", 147),
            new City("Aix-en-Provence", 145),
            new City("Le Mans", 145),
            new City("Brest", 140),
            new City("Tours", 136),
            new City("Amiens", 134),
            new City("Limoges", 130),
            new City("Annecy", 130),
            new City("Boulogne-Billancourt", 121),
            new City("Perpignan", 120),
            new City("Metz", 120),
            new City("Besançon", 119),
            new City("Orléans", 116),
            new City("Rouen", 114),
            new City("Montreuil", 111),
            new City("Argenteuil", 110),
            new City("Mulhouse", 108),
            new City("Caen", 108),
            new City("Nancy", 104),
            new City("Roubaix", 99),
            new City("Tourcoing", 98),
            new City("Nanterre", 96),
            new City("Vitry-sur-Seine", 95),
            new City("Créteil", 92),
            new City("Avignon", 91),
            new City("Poitiers", 89),
            new City("Aubervilliers", 88),
            new City("Dunkerque", 87),
            new City("Colombes", 86),
            new City("Versailles", 84),
            new City("Courbevoie", 82),
            new City("Béziers", 79),
            new City("Rueil-Malmaison", 79),
            new City("La Rochelle", 77),
            new City("Pau", 76),
            new City("Antibes", 75),
            new City("Cannes", 74),
            new City("Saint-Nazaire", 72),
            new City("Mérignac", 72),
            new City("Ajaccio", 72),
            new City("Colmar", 67),
            new City("Calais", 67),
            new City("Cergy", 66),
            new City("Bourges", 64),
            new City("Valence", 64),
            new City("Quimper", 63),
            new City("Troyes", 62),
            new City("Villeneuve-d’Ascq", 62),
            new City("Montauban", 61),
            new City("Chambéry", 60),
            new City("Niort", 59),
            new City("Sarcelles", 58),
            new City("Lorient", 57),
            new City("Hyères", 56),
            new City("Beauvais", 56),
            new City("Meaux", 55),
            new City("Cholet", 54),
            new City("Vannes", 54),
            new City("Fréjus", 54),
            new City("Saint-Quentin", 53),
            new City("Bayonne", 52),
            new City("Arles", 51),
            new City("Grasse", 50),
            new City("Laval", 49),
            new City("Albi", 49),
            new City("Bastia", 48),
            new City("Évreux", 47),
            new City("Saint-Malo", 47),
            new City("Carcassonne", 46),
            new City("Blois", 46),
            new City("Brive-la-Gaillarde", 46),
            new City("Belfort", 46),
            new City("Charleville-Mézières", 46),
            new City("Saint-Brieuc", 45),
            new City("Sète", 44),
            new City("Châteauroux", 43),
            new City("Alès", 43),
            new City("Tarbes", 42),
            new City("Angoulême", 41),
            new City("Gap", 41),
            new City("Arras", 41),
            new City("Compiègne", 41),
            new City("Melun", 41),
            new City("Thionville", 41),
            new City("Bourg-en-Bresse", 41),
            new City("Chartres", 39),
            new City("Douai", 39),
            new City("Annemasse", 37),
            new City("Auxerre", 35),
            new City("Haguenau", 35),
            new City("Mâcon", 34),
            new City("Roanne", 34),
            new City("Nevers", 33),
            new City("Agen", 32),
            new City("Épinal", 31),
            new City("Lens", 31),
            new City("Périgueux", 30),
            new City("Vienne", 30),
            new City("Menton", 30),
            new City("Saumur", 26),
            new City("Biarritz", 25),
            new City("Aurillac", 25),
            new City("Vichy", 25),
            new City("Rodez", 24),
            new City("Millau", 22),
            new City("Dax", 21),
            new City("Lannion", 20),
            new City("Moulins", 19),
            new City("Cahors", 19),
            new City("Le Puy-en-Velay", 19),
            new City("Digne-les-Bains", 16),
            new City("Morlaix", 15),
            new City("Granville", 12),
            new City("Mende", 12),
            new City("Foix", 10),
            new City("Honfleur", 7));

    private static final int TOTAL_POPULATION =
            CITIES.stream().mapToInt(City::population).sum();

    private record City(String name, int population) {}

    /** {@code activity}: relative order frequency, log-normal around 1. */
    private record Customer(String name, String city, boolean business, double activity) {}

    private OrderGenerator() {}

    /** {@code count} orders with ids {@code ORD-000001} to {@code count}, the same for the same seed. */
    static List<Order> generate(int count, long seed) {
        Random random = new Random(seed);
        List<Customer> customers = customers(Math.clamp(count / 6, 40, 30_000), random);
        double[] cumulative = new double[customers.size()];
        double sum = 0;
        for (int c = 0; c < cumulative.length; c++) {
            sum += customers.get(c).activity();
            cumulative[c] = sum;
        }
        List<Order> orders = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            // Drawn by activity: a few customers order ten times more than most.
            int found = Arrays.binarySearch(cumulative, random.nextDouble() * sum);
            Customer customer = customers.get(Math.min(found < 0 ? -found - 1 : found, customers.size() - 1));
            String city = random.nextInt(100) < 85 ? customer.city() : city(random);
            orders.add(
                    new Order("ORD-%06d".formatted(i), customer.name(), city, amount(customer, random), date(random)));
        }
        return orders;
    }

    private static List<Customer> customers(int count, Random random) {
        List<Customer> customers = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String last = pick(LAST_NAMES, random);
            boolean business = random.nextInt(100) < 30;
            String name = business
                    ? pick(TRADES, random) + " " + last + pick(BUSINESS_SUFFIXES, random)
                    : pick(FIRST_NAMES, random) + " " + last;
            customers.add(new Customer(name, city(random), business, Math.exp(0.8 * random.nextGaussian())));
        }
        return customers;
    }

    private static String city(Random random) {
        int target = random.nextInt(TOTAL_POPULATION);
        for (City city : CITIES) {
            target -= city.population();
            if (target < 0) {
                return city.name();
            }
        }
        throw new IllegalStateException("unreachable");
    }

    /** Log-normal: median 60 EUR for a person, three times more for a business, from 2 to 25,000 EUR. */
    private static BigDecimal amount(Customer customer, Random random) {
        double median = customer.business() ? 180 : 60;
        double euros = Math.clamp(median * Math.exp(0.95 * random.nextGaussian()), 2, 25_000);
        return BigDecimal.valueOf(euros).setScale(2, RoundingMode.HALF_EVEN);
    }

    /** A day of the year, one order in six in the weeks before Christmas. */
    private static LocalDate date(Random random) {
        LocalDate start = LocalDate.of(YEAR, 1, 1);
        if (random.nextInt(6) == 0) {
            return LocalDate.of(YEAR, 11, 20).plusDays(random.nextInt(35));
        }
        return start.plusDays(random.nextInt(start.lengthOfYear()));
    }

    private static <T> T pick(List<T> values, Random random) {
        return values.get(random.nextInt(values.size()));
    }
}
