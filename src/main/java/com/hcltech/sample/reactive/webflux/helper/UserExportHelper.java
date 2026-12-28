package com.hcltech.sample.reactive.webflux.helper;

import com.hcltech.sample.reactive.webflux.dto.UserDto;
import org.springframework.stereotype.Service;

import java.util.regex.Pattern;

@Service
public class UserExportHelper {
    private static final Pattern CSV_SPECIAL_CHARACTERS = Pattern.compile("[,\"\r\n]");
    private static final String FORMULA_TRIGGERS = "=+-@\t\r";

    public String toCsv(UserDto user) {
        return String.join(",", String.valueOf(user.id()), String.valueOf(user.tenantId()), escape(user.username()),
                escape(user.email()), user.createdAt(), user.updatedAt());
    }

    // CSV injection: spreadsheets evaluate cells starting with these characters as formulas,
    // so prefix a single quote to force them to be treated as text.
    private String neutralizeFormula(String field) {
        if (!field.isEmpty() && FORMULA_TRIGGERS.indexOf(field.charAt(0)) >= 0) {
            return "'" + field;
        }
        return field;
    }

    // RFC 4180: a field holding a comma, double quote, CR or LF is wrapped in double quotes and
    // every embedded double quote is doubled. A missing (null) value is an empty field.
    private String escape(String field) {
        if (field == null) {
            return "";
        }
        field = neutralizeFormula(field);
        if (!CSV_SPECIAL_CHARACTERS.matcher(field).find()) {
            return field;
        }
        return '"' + field.replace("\"", "\"\"") + '"';
    }
}
