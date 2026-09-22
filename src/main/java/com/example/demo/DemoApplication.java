// package com.example.demo;

// import org.springframework.boot.SpringApplication;
// import org.springframework.boot.autoconfigure.SpringBootApplication;

// // import java.sql.Connection;
// // import java.sql.DriverManager;
// // import java.sql.PreparedStatement;
// // import java.sql.ResultSet;
// // import java.sql.Statement;

// // @SpringBootApplication
// public class DemoApplication {

// 	public static void main(String[] args) {
// 	SpringApplication.run(DemoApplication.class, args);
// 	}

// 	// public static void main(String[] args) {

// 	// 	String url = "jdbc:postgresql://localhost:5432/demo_db";
// 	// 	String username = "postgres";
// 	// 	String password = "Tryhackme%777";

// 	// 	try {
// 	// 		Connection connection = DriverManager.getConnection(url, username, password);

// 	// 		System.out.println("Connected to PostgreSQL!");
// 	// 		// Statement st = connection.createStatement();
// 	// 		// String sql = "9";
// 	// 		// st.executeQuery(sql);
// 	// 		// ResultSet rs = st.getResultSet();

// 	// 		// while (rs.next()) {
// 	// 		// System.out.println("ID: " + rs.getInt("id"));
// 	// 		// System.out.println("Name: " + rs.getString("name"));
// 	// 		// System.out.println("Email: " + rs.getString("email"));
// 	// 		// System.out.println("Age: " + rs.getInt("age"));
// 	// 		// System.out.println("----------------");
// 	// 		// }
// 	// 		String sql = "SELECT id, name, email FROM users WHERE id = ?";
// 	// 		PreparedStatement preparedStatement = connection.prepareStatement(sql);
// 	// 		preparedStatement.setLong(1, 1L);
// 	// 		ResultSet resultSet = preparedStatement.executeQuery();

// 	// 		while (resultSet.next()) {

// 	// 			long id = resultSet.getLong("id");

// 	// 			String name = resultSet.getString("name");

// 	// 			String email = resultSet.getString("email");

// 	// 			System.out.println(id);
// 	// 			System.out.println(name);
// 	// 			System.out.println(email);
// 	// 		}

// 	// 		System.out.println("Database connection closed.");
// 	// 		connection.close();

// 	// 	} catch (Exception e) {
// 	// 		e.printStackTrace();
// 	// 	}
// 	// }

// }


package com.example.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.boot.WebApplicationType;

@SpringBootApplication
public class DemoApplication {

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }
	public static void main(String[] args) {
        SpringApplication.run(DemoApplication.class, args);
    }
}

// @SpringBootApplication
// public class DemoApplication {
//     public static void main(String[] args) {
//         SpringApplication app = new SpringApplication(DemoApplication.class);
//         app.setWebApplicationType(WebApplicationType.NONE);
//         app.run(args);
//     }
// }