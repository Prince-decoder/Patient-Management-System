package com.ashu.patientservice.mapper;

import com.ashu.patientservice.Controller.PatientRequestDTO;
import com.ashu.patientservice.DTO.PatientDTO;
import com.ashu.patientservice.Model.Patient;

import java.time.LocalDate;
import java.time.LocalDateTime;

public class PatientMapper {

    public static PatientDTO toPatientDTO(Patient patient) {
        PatientDTO patientDTO = new PatientDTO();
        patientDTO.setId(patient.getId().toString());
        patientDTO.setName(patient.getName());
        patientDTO.setAddress(patient.getAddress());
        patientDTO.setEmail(patient.getEmail());
        patientDTO.setDateOfBirth(patient.getDateOfBirth().toString());
        return patientDTO;
    }
    public static Patient toPatient(PatientRequestDTO patientDTO) {
        Patient patient = new Patient();
        patient.setAddress(patientDTO.getAddress());
        patient.setEmail(patientDTO.getEmail());
        patient.setName(patientDTO.getName());
        patient.setDateOfBirth(LocalDate.parse(patientDTO.getDateOfBirth()));
        return patient;
    }
    public static Patient updatingPatient(Patient patient,PatientRequestDTO patientDTO) {
        patient.setAddress(patientDTO.getAddress());
        patient.setEmail(patientDTO.getEmail());
        patient.setName(patientDTO.getName());
        patient.setDateOfBirth(LocalDate.parse(patientDTO.getDateOfBirth()));
        return patient;
    }
}
