import { outages } from '../contract/outages';
import { on } from '../support/brokers';

on('postgres', outages);
